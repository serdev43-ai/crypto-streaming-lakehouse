"""Anomaly scores for one final 1m candle, as plain Python (no Spark) so they are unit-testable.

The gold trades batch collects, per symbol, the candle being evaluated plus the final candles
and spread minutes before it (a few hundred rows at most) and calls `evaluate` on the driver.

Rules (thresholds from Settings):
- price: z-score of this minute's log return against the log returns of the previous
  `HISTORY_CANDLES` candles, flagged when |z| > z_threshold;
- volume: volume / median volume of those candles, flagged when > volume_multiple;
- spread: this minute's average spread in bps, flagged when above the 99th percentile of the
  previous `SPREAD_HISTORY_MINUTES` per-minute averages.

Floats are fine here: these are scores, not prices or quantities. History may have gaps (no
trades in a minute); the previous N candles are used as they are, not resampled.
"""

from __future__ import annotations

import itertools
import math
import statistics
from collections.abc import Sequence
from dataclasses import dataclass

HISTORY_CANDLES = 30
SPREAD_HISTORY_MINUTES = 60
MIN_HISTORY = 10  # fewer prior points than this → no score, no flag


@dataclass(frozen=True)
class AnomalyScore:
    log_return: float | None
    return_z: float | None
    median_volume: float | None
    volume_ratio: float | None
    spread_bps: float | None
    spread_p99_bps: float | None
    history_candles: int
    is_price_anomaly: bool
    is_volume_anomaly: bool
    is_spread_anomaly: bool

    @property
    def is_anomaly(self) -> bool:
        return self.is_price_anomaly or self.is_volume_anomaly or self.is_spread_anomaly


def log_returns(closes: Sequence[float]) -> list[float]:
    """ln(c[i] / c[i-1]); log returns add up across minutes and are symmetric for up/down."""
    return [math.log(b / a) for a, b in itertools.pairwise(closes) if a > 0 and b > 0]


def zscore(value: float, sample: Sequence[float]) -> float | None:
    """(value - mean) / sample stdev; None when the sample is too small or flat."""
    if len(sample) < MIN_HISTORY:
        return None
    stdev = statistics.stdev(sample)
    if stdev == 0:
        return None
    return (value - statistics.fmean(sample)) / stdev


def percentile(values: Sequence[float], q: float) -> float | None:
    """Linear interpolation between closest ranks (numpy's default), q in [0, 1]."""
    if not values:
        return None
    ordered = sorted(values)
    pos = (len(ordered) - 1) * q
    lo = math.floor(pos)
    hi = math.ceil(pos)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo)


def evaluate(
    close: float,
    volume: float,
    history_closes: Sequence[float],
    history_volumes: Sequence[float],
    spread_bps: float | None,
    spread_history_bps: Sequence[float],
    *,
    z_threshold: float,
    volume_multiple: float,
) -> AnomalyScore:
    """Score one candle. `history_*` are the previous candles, oldest first, excluding this one."""
    closes = list(history_closes[-HISTORY_CANDLES:])
    volumes = list(history_volumes[-HISTORY_CANDLES:])

    ret = log_returns([closes[-1], close])[0] if closes and closes[-1] > 0 and close > 0 else None
    z = zscore(ret, log_returns(closes)) if ret is not None else None

    median_volume = statistics.median(volumes) if len(volumes) >= MIN_HISTORY else None
    ratio = volume / median_volume if median_volume else None

    spreads = list(spread_history_bps[-SPREAD_HISTORY_MINUTES:])
    p99 = percentile(spreads, 0.99) if len(spreads) >= MIN_HISTORY else None

    return AnomalyScore(
        log_return=ret,
        return_z=z,
        median_volume=median_volume,
        volume_ratio=ratio,
        spread_bps=spread_bps,
        spread_p99_bps=p99,
        history_candles=len(closes),
        is_price_anomaly=z is not None and abs(z) > z_threshold,
        is_volume_anomaly=ratio is not None and ratio > volume_multiple,
        is_spread_anomaly=spread_bps is not None and p99 is not None and spread_bps > p99,
    )
