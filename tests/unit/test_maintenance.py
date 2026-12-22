from __future__ import annotations

from datetime import UTC, datetime

from csl.batch.maintenance import (
    TABLES,
    FileStats,
    orphan_statement,
    report,
    rewrite_statement,
)

NOW = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)


def test_silver_is_sorted_and_gold_leaves_today_to_the_stream() -> None:
    assert "strategy => 'sort'" in rewrite_statement("lake", "silver.trades", NOW)
    bronze = rewrite_statement("lake", "bronze.trades_raw", NOW)
    assert "strategy" not in bronze
    assert "where" not in bronze
    gold = rewrite_statement("lake", "gold.ohlcv_1m", NOW)
    assert "where => \"window_start < TIMESTAMP '2026-12-22 00:00:00'\"" in gold


def test_orphans_are_a_dry_run_unless_asked_and_never_younger_than_three_days() -> None:
    dry = orphan_statement("lake", "silver.trades", NOW, delete=False)
    assert "dry_run => true" in dry
    assert "older_than => TIMESTAMP '2026-12-19 14:30:00'" in dry
    assert "dry_run => false" in orphan_statement("lake", "silver.trades", NOW, delete=True)


def test_report_has_one_line_per_table() -> None:
    before = {t: FileStats(10, 10 * 8192) for t in TABLES}
    after = {t: FileStats(1, 81920) for t in TABLES}
    lines = report(before, after).splitlines()
    assert len(lines) == len(TABLES) + 1
    assert "8.0" in lines[1]
    assert "80.0" in lines[1]
    assert FileStats(0, 0).avg_kb == 0.0
