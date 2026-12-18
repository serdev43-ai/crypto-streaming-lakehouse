"""Resilient Binance combined-stream client.

One `ShardSupervisor` owns one combined-stream URL (≤ 1024 streams, Binance's per-connection
limit) and keeps exactly one healthy `Session` open:

* reconnect with exponential backoff + full jitter after any failure; the backoff resets only
  after a session stayed up for `backoff_reset_after_s`, so a flapping link cannot hammer
  Binance's 300-attempts-per-5-minutes limit;
* proactive rotation before Binance's 24 h forced disconnect, and immediately when the server
  announces a `serverShutdown`: *make-before-break* — the new session must deliver its first
  frame before the old one is closed, so there is no blind window. Both deliver frames during
  the overlap; `TradeSequencer` drops the duplicates by trade id;
* a read timeout: no frame for `read_timeout_s` → the link is considered dead even if TCP says
  otherwise. websockets also answers Binance's 20 s pings and sends its own.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosed, ConnectionClosedOK, InvalidHandshake

from csl.common.logging import get_logger
from csl.producer import metrics
from csl.producer.backoff import Backoff

Sink = Callable[[str, int], Awaitable[None]]
"""Receives (raw frame text, receive time in epoch ms)."""

log = get_logger("csl.producer.ws")

_connected = {"sessions": 0}  # mutable module state, shared by all supervisors in the process


def connected_sessions() -> int:
    """Sessions that delivered at least one frame and are still open (read by /healthz)."""
    return _connected["sessions"]


def _set_connected(delta: int) -> None:
    _connected["sessions"] += delta
    metrics.WS_CONNECTED.set(_connected["sessions"])


def stream_names(symbols: Iterable[str], kinds: Iterable[str]) -> list[str]:
    kinds = list(kinds)
    return [f"{s.lower()}@{k}" for s in symbols for k in kinds]


def shard(names: Sequence[str], max_per_connection: int) -> list[list[str]]:
    """Split stream names into chunks that respect the per-connection stream limit."""
    if max_per_connection < 1:
        raise ValueError("max_per_connection must be >= 1")
    return [
        list(names[i : i + max_per_connection]) for i in range(0, len(names), max_per_connection)
    ]


def combined_url(base: str, names: Sequence[str]) -> str:
    if not names:
        raise ValueError("at least one stream is required")
    return f"{base.rstrip('/')}/stream?streams={'/'.join(names)}"


def is_server_shutdown(text: str) -> bool:
    """`{"stream":"!serverShutdown","data":{"e":"serverShutdown",...}}` per the Binance docs.

    A cheap substring test first: it runs on every frame, and real market frames never contain
    the word.
    """
    return "serverShutdown" in text


class Session:
    """One WebSocket connection; ends with a reason string."""

    def __init__(
        self,
        url: str,
        sink: Sink,
        *,
        read_timeout_s: float,
        open_timeout_s: float,
        connect: Callable[..., Any] = ws_connect,
        name: str = "session",
    ) -> None:
        self.url = url
        self.name = name
        self._sink = sink
        self._read_timeout_s = read_timeout_s
        self._open_timeout_s = open_timeout_s
        self._connect = connect
        self._ws: Any = None
        self._close_requested = False
        self.ready = asyncio.Event()
        self.shutdown_notice = asyncio.Event()
        self.started_at: float | None = None
        self.ended_at: float | None = None
        self.task: asyncio.Task[str] | None = None

    def start(self) -> None:
        self.task = asyncio.create_task(self._run(), name=self.name)

    @property
    def lifetime_s(self) -> float:
        if self.started_at is None:
            return 0.0
        return (self.ended_at or time.monotonic()) - self.started_at

    async def close(self) -> None:
        self._close_requested = True
        if self._ws is not None:
            with contextlib.suppress(Exception):
                await self._ws.close()
        if self.task is not None and not self.task.done():
            try:
                await asyncio.wait_for(asyncio.shield(self.task), timeout=5)
            except TimeoutError:
                self.task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self.task

    async def _run(self) -> str:
        try:
            async with self._connect(
                self.url,
                open_timeout=self._open_timeout_s,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=2**20,
            ) as ws:
                self._ws = ws
                self.started_at = time.monotonic()
                log.info("ws_connected", session=self.name)
                while True:
                    try:
                        frame = await asyncio.wait_for(ws.recv(), timeout=self._read_timeout_s)
                    except TimeoutError:
                        log.warning(
                            "ws_read_timeout", session=self.name, timeout_s=self._read_timeout_s
                        )
                        return "read_timeout"
                    recv_ms = time.time_ns() // 1_000_000
                    text = frame if isinstance(frame, str) else frame.decode("utf-8", "replace")
                    if is_server_shutdown(text):
                        log.warning(
                            "ws_server_shutdown_notice", session=self.name, frame=text[:300]
                        )
                        self.shutdown_notice.set()
                        continue
                    if not self.ready.is_set():
                        self.ready.set()
                        _set_connected(+1)
                    await self._sink(text, recv_ms)
        except ConnectionClosedOK:
            return "closed" if self._close_requested else "server_closed"
        except ConnectionClosed as exc:
            log.warning("ws_connection_lost", session=self.name, error=str(exc))
            return "closed" if self._close_requested else "connection_lost"
        except (OSError, InvalidHandshake, TimeoutError) as exc:
            log.warning("ws_connect_error", session=self.name, error=repr(exc))
            return "connect_error"
        finally:
            self.ended_at = time.monotonic()
            if self.ready.is_set():
                _set_connected(-1)


class ShardSupervisor:
    def __init__(
        self,
        url: str,
        sink: Sink,
        stop: asyncio.Event,
        *,
        read_timeout_s: float = 30.0,
        open_timeout_s: float = 15.0,
        rotate_after_s: float = 23 * 3600 + 50 * 60,
        backoff: Backoff | None = None,
        backoff_reset_after_s: float = 60.0,
        connect: Callable[..., Any] = ws_connect,
        name: str = "shard-0",
    ) -> None:
        self.url = url
        self.name = name
        self._sink = sink
        self._stop = stop
        self._read_timeout_s = read_timeout_s
        self._open_timeout_s = open_timeout_s
        self.rotate_after_s = rotate_after_s
        self.backoff = backoff or Backoff()
        self._backoff_reset_after_s = backoff_reset_after_s
        self._connect = connect
        self._seq = 0
        self.active: Session | None = None

    def _new_session(self) -> Session:
        self._seq += 1
        return Session(
            self.url,
            self._sink,
            read_timeout_s=self._read_timeout_s,
            open_timeout_s=self._open_timeout_s,
            connect=self._connect,
            name=f"{self.name}/s{self._seq}",
        )

    async def _sleep_or_stop(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)

    async def _open_once(self) -> Session | None:
        """Start a session and wait until it delivers its first frame (or fails)."""
        session = self._new_session()
        session.start()
        assert session.task is not None
        ready = asyncio.ensure_future(session.ready.wait())
        stopped = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({ready, stopped, session.task}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            ready.cancel()
            stopped.cancel()
        if session.ready.is_set() and not self._stop.is_set():
            return session
        if not session.task.done():
            await session.close()
        reason = session.task.result() if not session.task.cancelled() else "cancelled"
        if not self._stop.is_set():
            metrics.RECONNECTS.labels(reason=reason).inc()
        return None

    async def _open_until_ready(self) -> Session | None:
        while not self._stop.is_set():
            session = await self._open_once()
            if session is not None:
                return session
            delay = self.backoff.next_delay()
            log.info(
                "ws_backoff", shard=self.name, attempt=self.backoff.attempt, delay_s=round(delay, 2)
            )
            await self._sleep_or_stop(delay)
        return None

    async def run(self) -> None:
        try:
            while not self._stop.is_set():
                if self.active is None:
                    self.active = await self._open_until_ready()
                    if self.active is None:
                        break
                active = self.active
                assert active.task is not None and active.started_at is not None
                rotate_in = max(0.0, active.started_at + self.rotate_after_s - time.monotonic())
                notice = asyncio.ensure_future(active.shutdown_notice.wait())
                stopped = asyncio.ensure_future(self._stop.wait())
                try:
                    await asyncio.wait(
                        {active.task, notice, stopped},
                        timeout=rotate_in,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    notice.cancel()
                    stopped.cancel()
                if self._stop.is_set():
                    break
                if active.task.done():
                    await self._on_session_end(active)
                    continue
                await self._rotate(active)
        finally:
            if self.active is not None:
                await self.active.close()
                self.active = None

    async def _on_session_end(self, session: Session) -> None:
        assert session.task is not None
        reason = session.task.result()
        metrics.RECONNECTS.labels(reason=reason).inc()
        stable = session.lifetime_s >= self._backoff_reset_after_s
        log.warning(
            "ws_session_ended",
            shard=self.name,
            reason=reason,
            lifetime_s=round(session.lifetime_s, 1),
        )
        self.active = None
        if stable:
            self.backoff.reset()
        else:
            # A session that died young does not prove the link is healthy: keep backing off.
            await self._sleep_or_stop(self.backoff.next_delay())

    async def _rotate(self, old: Session) -> None:
        reason = "server_shutdown" if old.shutdown_notice.is_set() else "rotation"
        log.info("ws_rotation_start", shard=self.name, reason=reason, old=old.name)
        new = await self._open_once()
        if new is None:
            # Old session keeps running; try again after a backoff delay.
            await self._sleep_or_stop(self.backoff.next_delay())
            return
        metrics.RECONNECTS.labels(reason=reason).inc()
        self.active = new
        await old.close()
        log.info("ws_rotation_done", shard=self.name, reason=reason, old=old.name, new=new.name)


async def replay_file(path: Path, sink: Sink, stop: asyncio.Event, speed: float = 1.0) -> int:
    """Feed a recorded JSONL capture through the same sink as live frames.

    Used when Binance is unreachable (and in tests). With speed > 0 the pauses between trades
    follow their exchange event times (E), divided by `speed`; quotes carry no time, so they
    are sent without a pause.
    """
    sent = 0
    prev_event_ms: int | None = None
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if stop.is_set():
                break
            text = line.rstrip("\n")
            if not text:
                continue
            if speed > 0:
                event_ms = _event_time_ms(text)
                if event_ms is not None:
                    if prev_event_ms is not None and event_ms > prev_event_ms:
                        await asyncio.sleep((event_ms - prev_event_ms) / 1000 / speed)
                    prev_event_ms = event_ms
            await sink(text, time.time_ns() // 1_000_000)
            sent += 1
    return sent


def _event_time_ms(text: str) -> int | None:
    """Exchange event time of a trade frame, or None (quotes, malformed lines)."""
    try:
        value = json.loads(text).get("data", {}).get("E")
    except (ValueError, AttributeError):
        return None
    return value if isinstance(value, int) else None
