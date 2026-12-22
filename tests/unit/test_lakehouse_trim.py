from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from csl.batch.lakehouse_trim import (
    PARTITION_COLUMNS,
    SNAPSHOT_ONLY,
    cutoff_day,
    delete_statements,
)
from csl.streaming import ddl


def test_cutoff_keeps_whole_days_including_today() -> None:
    assert cutoff_day(date(2026, 12, 19), 1) == date(2026, 12, 19)
    assert cutoff_day(date(2026, 12, 19), 3) == date(2026, 12, 17)
    with pytest.raises(ValueError):
        cutoff_day(date(2026, 12, 19), 0)


def test_deletes_are_partition_aligned_and_never_touch_gold() -> None:
    now = datetime(2026, 12, 19, 14, 30, tzinfo=UTC)
    stmts = delete_statements("lake", 3, now)

    assert len(stmts) == len(PARTITION_COLUMNS)
    assert not any(s.startswith("DELETE FROM lake.gold") for s in stmts)
    assert stmts[0] == (
        "DELETE FROM lake.bronze.trades_raw WHERE trade_time < TIMESTAMP '2026-12-17 00:00:00'"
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
        spec = block.split("PARTITIONED BY (")[1]
        assert spec.startswith((f"days({column})", f"{column},")), table
