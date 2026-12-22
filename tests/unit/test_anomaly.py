from __future__ import annotations

import math
import sys
from types import SimpleNamespace
from typing import Any

import pytest
from prometheus_client import REGISTRY

from csl.common.config import Settings
from csl.quality import anomaly
from csl.serving.clickhouse import ClickHouseSink
from csl.streaming import metrics
from csl.streaming.gold import US, floor_us

FLAT = [100.0] * 31
ZIGZAG = [100.0 + (1 if i % 2 else -1) * 0.1 for i in range(31)]  # returns alternate ± ~0.002


def test_log_returns_skip_non_positive_prices() -> None:
    assert anomaly.log_returns([100.0, 110.0]) == [pytest.approx(math.log(1.1))]
    assert anomaly.log_returns([100.0, 0.0, 110.0]) == []


def test_zscore_needs_enough_varied_history() -> None:
    assert anomaly.zscore(1.0, [0.0] * 5) is None  # too short
    assert anomaly.zscore(1.0, [0.0] * 20) is None  # flat: stdev 0
    sample = [float(i % 2) for i in range(20)]  # mean 0.5, sample stdev ≈ 0.5130
    assert anomaly.zscore(1.0, sample) == pytest.approx(0.5 / 0.51298918, rel=1e-6)


def test_percentile_interpolates_like_numpy() -> None:
    values = [float(v) for v in range(1, 101)]  # 1..100
    assert anomaly.percentile(values, 0.99) == pytest.approx(99.01)
    assert anomaly.percentile(values, 0.5) == pytest.approx(50.5)
    assert anomaly.percentile([], 0.99) is None


def test_quiet_minute_is_not_an_anomaly() -> None:
    score = anomaly.evaluate(
        100.1,
        10.0,
        ZIGZAG,
        [10.0] * 31,
        1.0,
        [1.0 + 0.01 * i for i in range(60)],
        z_threshold=3,
        volume_multiple=5,
    )
    assert score.history_candles == 30
    assert score.return_z is not None and abs(score.return_z) < 3
    assert score.volume_ratio == pytest.approx(1.0)
    assert not score.is_anomaly


def test_price_jump_volume_spike_and_spread_blowout_are_flagged() -> None:
    score = anomaly.evaluate(
        103.0,  # +3 % after a ±0.2 % zigzag
        60.0,  # 6x the median volume
        ZIGZAG,
        [10.0] * 31,
        5.0,  # far above the trailing p99 (~1.59)
        [1.0 + 0.01 * i for i in range(60)],
        z_threshold=3,
        volume_multiple=5,
    )
    assert score.is_price_anomaly and score.return_z is not None and score.return_z > 3
    assert score.is_volume_anomaly and score.volume_ratio == pytest.approx(6.0)
    assert score.is_spread_anomaly
    assert score.spread_p99_bps == pytest.approx(
        anomaly.percentile([1 + 0.01 * i for i in range(60)], 0.99)
    )
    assert score.is_anomaly


def test_short_history_gives_no_scores_and_no_flags() -> None:
    score = anomaly.evaluate(
        200.0, 1000.0, FLAT[:5], [1.0] * 5, 50.0, [1.0] * 5, z_threshold=3, volume_multiple=5
    )
    assert score.return_z is None and score.median_volume is None and score.spread_p99_bps is None
    assert not score.is_anomaly
    assert score.log_return == pytest.approx(math.log(2.0))


def test_missing_spread_minute_does_not_flag() -> None:
    score = anomaly.evaluate(
        100.0, 10.0, FLAT, [10.0] * 31, None, [1.0] * 60, z_threshold=3, volume_multiple=5
    )
    assert not score.is_spread_anomaly


def test_floor_us_aligns_to_window_start() -> None:
    t = 1_797_600_123_456_789  # some microsecond timestamp
    assert floor_us(t, 60) % (60 * US) == 0
    assert 0 <= t - floor_us(t, 60) < 60 * US
    assert floor_us(t, 300) <= floor_us(t, 60)


def test_record_gold_counts_windows_revisions_and_anomalies() -> None:
    def value(name: str, **labels: str) -> float:
        return REGISTRY.get_sample_value(name, labels) or 0.0

    before = value("gold_final_window_revisions_total", query="gold_test")
    metrics.record_gold(
        "gold_test",
        {
            "windows_1m": 3,
            "windows_5m": 1,
            "revisions": 2,
            "anomalies": 1,
            "watermark_us": 1_797_595_170_500_000,
        },
    )
    assert value("gold_watermark_timestamp_seconds", query="gold_test") == 1797595170.5
    assert value("gold_windows_written_total", query="gold_test", kind="1m") == 3
    assert value("gold_windows_written_total", query="gold_test", kind="5m") == 1
    assert value("gold_final_window_revisions_total", query="gold_test") == before + 2
    assert value("gold_anomalies_total", query="gold_test") == 1


class FakeClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, list[list[Any]], list[str]]] = []

    def insert(self, table: str, data: list[list[Any]], column_names: list[str]) -> None:
        self.calls.append((table, data, column_names))


def test_clickhouse_sink_inserts_rows_in_column_order(monkeypatch: pytest.MonkeyPatch) -> None:
    sink = ClickHouseSink(Settings(_env_file=None))  # type: ignore[call-arg]
    client = FakeClient()
    connects: list[int] = []

    def connect() -> FakeClient:
        connects.append(1)
        return client

    monkeypatch.setattr(sink, "_connect", connect)
    sink.insert_rows("ohlcv_1m", [])
    assert connects == []  # nothing to write → no connection
    rows = [{"symbol": "BTCUSDT", "close": 1}, {"symbol": "ETHUSDT", "close": 2}]
    sink.insert_rows("ohlcv_1m", rows)
    sink.insert_rows("ohlcv_1m", rows[:1])
    assert connects == [1]  # connected once, reused
    assert client.calls[0] == ("ohlcv_1m", [["BTCUSDT", 1], ["ETHUSDT", 2]], ["symbol", "close"])


def test_clickhouse_client_has_no_session(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two gold queries share the client; within one session ClickHouse rejects parallel inserts."""
    seen: dict[str, Any] = {}
    fake = SimpleNamespace(get_client=lambda **kw: seen.update(kw) or FakeClient())
    monkeypatch.setitem(sys.modules, "clickhouse_connect", fake)
    sink = ClickHouseSink(Settings(_env_file=None))  # type: ignore[call-arg]
    sink.insert_rows("ohlcv_1m", [{"symbol": "BTCUSDT"}])
    assert seen["autogenerate_session_id"] is False
