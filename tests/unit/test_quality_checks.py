from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from unittest.mock import MagicMock

from csl.quality.checks import Check, diff_rows, missing_symbols, report
from csl.quality.latency import fmt_ms
from csl.quality.verify_serving import TOO_EARLY, bounds, compare, without_dump


def test_report_fails_when_any_check_fails() -> None:
    text, code = report("t", [Check("a", True, "fine"), Check("b", False, "3 dupes")])
    assert code == 1
    assert text.splitlines() == ["t", "OK   a: fine", "FAIL b: 3 dupes", "1/2 checks passed"]
    assert report("t", [Check("a", True, "fine")])[1] == 0


def test_diff_rows_reports_missing_unexpected_and_changed_values() -> None:
    expected = {("BTC", 1): {"close": Decimal("1.50"), "n": 2}, ("BTC", 2): {"close": 1, "n": 1}}
    actual = {("BTC", 1): {"close": Decimal("1.5"), "n": 3}, ("ETH", 1): {"close": 1, "n": 1}}
    assert diff_rows(expected, actual, ["close", "n"]) == [
        "('BTC', 1) n: expected 2 got 3",  # 1.50 == 1.5: scale differences are not errors
        "missing ('BTC', 2)",
        "unexpected ('ETH', 1)",
    ]


def test_missing_symbols_ignores_case() -> None:
    assert missing_symbols(["btcusdt", "ethusdt"], ["BTCUSDT"]) == ["ETHUSDT"]


def test_serving_bounds_are_minute_aligned_and_settled() -> None:
    lo, hi = bounds(datetime(2026, 12, 21, 10, 7, 42, tzinfo=UTC))
    assert hi == int(datetime(2026, 12, 21, 10, 2, tzinfo=UTC).timestamp())
    assert hi - lo == 3600


def test_fmt_ms_handles_missing_values() -> None:
    assert fmt_ms([12.4, 1500.0, None]) == "p50=12 ms  p95=1,500 ms  p99=n/a"


def test_dump_trades_are_taken_off_before_comparing_with_clickhouse() -> None:
    gold = {
        ("BTCUSDT", 0): {"trade_count": 5},
        ("BTCUSDT", 60): {"trade_count": 7},
        ("BTCUSDT", 120): {"trade_count": 3},
    }
    dump = {("BTCUSDT", 60): 2, ("BTCUSDT", 120): 3}
    assert without_dump(gold, dump) == {
        ("BTCUSDT", 0): {"trade_count": 5},
        ("BTCUSDT", 60): {"trade_count": 5},
    }


def test_comparing_nothing_fails_and_says_why() -> None:
    """Found on a fresh clone: `make verify-serving` two minutes after the first start."""
    client, spark = MagicMock(), MagicMock()
    client.query.return_value.named_results.return_value = []
    spark.sql.return_value.collect.return_value = []
    check, _ = compare(spark, client, "lake", "ohlcv_1m", 0, 3600)
    assert not check.ok
    assert check.detail.endswith(TOO_EARLY)
