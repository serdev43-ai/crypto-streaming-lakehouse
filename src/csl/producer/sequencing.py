"""Per-symbol dedup and gap detection on Binance trade ids.

Binance trade ids increase by exactly 1 per symbol, so the id sequence itself tells us when we
missed trades (a reconnect, a slow consumer, laptop sleep) and when we see one twice (two
connections overlap during make-before-break rotation).

Design: instead of remembering every id we have seen (unbounded memory), we keep the highest id
per symbol plus the *ranges still missing*. An id below the high-water mark is accepted only if
it fills a missing range; otherwise it is a duplicate. Missing ranges become reported gaps after
a short grace period (the overlapping connection may still deliver them) and are kept a while
longer so very late fills are still accepted. Memory is O(open gaps), not O(trades).

State is in-process only: after a producer restart the first trade per symbol starts a new
sequence. Gaps across restarts are caught downstream by the silver completeness check.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field


class Decision(enum.Enum):
    ACCEPT = "accept"  # next id in sequence (or first id seen)
    FILL = "fill"  # an id inside a known missing range
    DUPLICATE = "duplicate"  # already delivered


@dataclass(frozen=True, slots=True)
class Gap:
    """A contiguous range of trade ids that did not arrive within the grace period."""

    symbol: str
    first_missing: int
    last_missing: int
    detected_at: float

    @property
    def size(self) -> int:
        return self.last_missing - self.first_missing + 1


@dataclass(slots=True)
class _Range:
    lo: int
    hi: int
    detected_at: float
    reported: bool = False


@dataclass(slots=True)
class _SymbolState:
    max_id: int
    missing: list[_Range] = field(default_factory=list)


class TradeSequencer:
    def __init__(self, grace_s: float = 5.0, retention_s: float = 600.0) -> None:
        self.grace_s = grace_s
        self.retention_s = retention_s
        self._state: dict[str, _SymbolState] = {}

    def observe(self, symbol: str, trade_id: int, now: float) -> Decision:
        state = self._state.get(symbol)
        if state is None:
            self._state[symbol] = _SymbolState(max_id=trade_id)
            return Decision.ACCEPT
        if trade_id == state.max_id + 1:
            state.max_id = trade_id
            return Decision.ACCEPT
        if trade_id > state.max_id + 1:
            state.missing.append(_Range(state.max_id + 1, trade_id - 1, now))
            state.max_id = trade_id
            return Decision.ACCEPT
        return Decision.FILL if self._fill(state, trade_id) else Decision.DUPLICATE

    @staticmethod
    def _fill(state: _SymbolState, trade_id: int) -> bool:
        for i, rng in enumerate(state.missing):
            if rng.lo <= trade_id <= rng.hi:
                # Split the range around the filled id; drop empty halves.
                parts = [
                    _Range(rng.lo, trade_id - 1, rng.detected_at, rng.reported),
                    _Range(trade_id + 1, rng.hi, rng.detected_at, rng.reported),
                ]
                state.missing[i : i + 1] = [p for p in parts if p.lo <= p.hi]
                return True
        return False

    def due_gaps(self, now: float) -> list[Gap]:
        """Ranges still missing after the grace period, each reported once; expire old ranges."""
        gaps: list[Gap] = []
        for symbol, state in self._state.items():
            kept: list[_Range] = []
            for rng in state.missing:
                if not rng.reported and now - rng.detected_at >= self.grace_s:
                    rng.reported = True
                    gaps.append(Gap(symbol, rng.lo, rng.hi, rng.detected_at))
                if now - rng.detected_at < self.retention_s:
                    kept.append(rng)
            state.missing = kept
        return gaps

    def open_ranges(self, symbol: str) -> list[tuple[int, int]]:
        state = self._state.get(symbol)
        return [(r.lo, r.hi) for r in state.missing] if state else []


class QuoteSequencer:
    """bookTicker updates supersede each other: anything not newer than the last one is stale.

    `u` is the order book update id, so it skips values whenever the top of book did not change;
    skipped ids are NOT gaps, which is why quotes get no gap detection.
    """

    def __init__(self) -> None:
        self._last: dict[str, int] = {}

    def is_new(self, symbol: str, update_id: int) -> bool:
        if update_id <= self._last.get(symbol, -1):
            return False
        self._last[symbol] = update_id
        return True
