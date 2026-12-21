from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from csl.batch.lakehouse_trim import (
    PARTITION_COLUMNS,
    SNAPSHOT_ONLY,
    cutoff_day,
    expire_statements,
    trim_statements,
)
from csl.streaming import ddl


def test_cutoff_keeps_whole_days_including_today() -> None:
    assert cutoff_day(date(2026, 12, 19), 1) == date(2026, 12, 19)
    assert cutoff_day(date(2026, 12, 19), 3) == date(2026, 12, 17)
    with pytest.raises(ValueError):
        cutoff_day(date(2026, 12, 19), 0)


def test_statements_are_partition_aligned_and_keep_the_last_hour_of_snapshots() -> None:
    now = datetime(2026, 12, 19, 14, 30, tzinfo=UTC)
    stmts = trim_statements("lake", 3, now)

    assert len(stmts) == 2 * len(PARTITION_COLUMNS) + len(SNAPSHOT_ONLY)
    assert not any(s.startswith("DELETE FROM lake.gold") for s in stmts)
    assert stmts[0] == (
        "DELETE FROM lake.bronze.trades_raw WHERE trade_time < TIMESTAMP '2026-12-17 00:00:00'"
    )
    # Deletes first, then expiry, so the snapshots the deletes create are expired too.
    assert stmts[len(PARTITION_COLUMNS)] == (
        "CALL lake.system.expire_snapshots(table => 'bronze.trades_raw', "
        "older_than => TIMESTAMP '2026-12-19 13:30:00', retain_last => 5)"
    )


def test_every_table_in_the_ddl_is_trimmed() -> None:
    created = {
        s.split("IF NOT EXISTS")[1].split("(")[0].strip()
        for s in ddl.statements()
        if s.startswith("CREATE TABLE")
    }
    assert set(PARTITION_COLUMNS) | set(SNAPSHOT_ONLY) == created
    text = "\n".join(ddl.statements())
    for table, column in PARTITION_COLUMNS.items():
        block = text.split(f"CREATE TABLE IF NOT EXISTS {table} (")[1].split("TBLPROPERTIES")[0]
        assert f"PARTITIONED BY (days({column}))" in block, table


def test_expiry_covers_every_table_including_gold() -> None:
    now = datetime(2026, 12, 19, 14, 30, tzinfo=UTC)
    stmts = expire_statements("lake", now)
    assert len(stmts) == len(PARTITION_COLUMNS) + len(SNAPSHOT_ONLY)
    assert all(s.startswith("CALL lake.system.expire_snapshots(") for s in stmts)
    assert any("'gold.ohlcv_1m'" in s for s in stmts)
