from __future__ import annotations

from csl.quality.drill_proof import same


def test_same_reports_missing_and_different_windows() -> None:
    expected = {("BTCUSDT", 60): 5, ("BTCUSDT", 120): 7}
    assert same("x", expected, dict(expected)).ok
    check = same("x", expected, {("BTCUSDT", 60): 5, ("BTCUSDT", 120): 6})
    assert not check.ok and "1 differ, first BTCUSDT at 120: 7 vs 6" in check.detail
    assert not same("x", expected, {("BTCUSDT", 60): 5}).ok


def test_an_empty_range_proves_nothing() -> None:
    assert not same("x", {}, {}).ok
