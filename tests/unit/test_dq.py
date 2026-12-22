from __future__ import annotations

from datetime import UTC, datetime

from csl.common.config import Settings
from csl.quality.dq import DqCheck, DqResult, build_checks, table

NOW = datetime(2026, 12, 22, 14, 3, tzinfo=UTC)


def test_threshold_is_the_largest_passing_value() -> None:
    check = DqCheck("c", "t", "", 0.001)
    assert DqResult(check, 0.001, "").ok
    assert not DqResult(check, 0.0011, "").ok
    assert not DqResult(check, None, "no rows").ok, "nothing to check is not a pass"
    assert not DqResult(check, 0.0, "error", error=True).ok


def test_checks_use_the_last_settled_hour() -> None:
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    checks = {c.name: c for c in build_checks(settings, NOW)}
    # 14:03 minus 5 minutes of settling is still in hour 13, so hour 12 is the last full one.
    assert "TIMESTAMP '2026-12-22 12:00:00'" in checks["volume_gold_vs_silver"].sql
    assert "TIMESTAMP '2026-12-22 13:00:00'" in checks["volume_gold_vs_silver"].sql
    assert len(checks) == 10


def test_report_counts_failures() -> None:
    check = DqCheck("dup", "t", "", 0)
    results = [DqResult(check, 0, ""), DqResult(check, 2, "x"), DqResult(check, None, "no rows")]
    text = table(results)
    assert text.count("FAIL") == 2
    assert text.endswith("1/3 checks passed")
