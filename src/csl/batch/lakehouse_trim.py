"""Keep the laptop lakehouse small: drop old day partitions and expire old snapshots.

Measured on 2026-12-19 (quiet Saturday traffic): bronze + silver grew about 1.9 GB/day and
~170 k objects/day in Garage, which is more than this laptop's disk can hold for long. Phase 5
adds proper maintenance (compaction, orphan files). Until then `make lakehouse-trim` keeps
`LAKEHOUSE_RETENTION_DAYS` whole days.

Why these statements:
- The DELETE predicate is on the partition source column and aligned to midnight UTC, so
  Iceberg drops whole `days(...)` partitions as a metadata-only delete and rewrites no files.
- `expire_snapshots` is what actually frees the bytes (hard delete profile in Lakekeeper, ADR
  0006). It keeps snapshots from the last hour, because the silver stream reads bronze
  snapshots incrementally and must not lose one it has not consumed yet. The silver read skips
  delete snapshots (`streaming-skip-delete-snapshots`), so the DELETE does not break it.

CLI: python -m csl.batch.lakehouse_trim [--days N]   (`make lakehouse-trim`)
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

from csl.common.config import get_settings
from csl.common.logging import configure_logging, get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

# table → column its day partitions are derived from (sql/iceberg_ddl/).
PARTITION_COLUMNS: dict[str, str] = {
    "bronze.trades_raw": "trade_time",
    "bronze.quotes_raw": "ingest_ts",
    "silver.trades": "trade_time",
    "silver.trades_rejected": "rejected_at",
    "silver.quotes": "ingest_ts",
    "silver.quotes_rejected": "rejected_at",
}
# Gold is small (~22 k candle rows a day) and is what dashboards read: its partitions are kept,
# only its old snapshots are expired (each 30 s MERGE adds one).
SNAPSHOT_ONLY = ("gold.ohlcv_1m", "gold.ohlcv_5m", "gold.spread_1m", "gold.anomalies_1m")
SNAPSHOT_GRACE = timedelta(hours=1)
RETAIN_LAST_SNAPSHOTS = 5


def cutoff_day(today: date, days: int) -> date:
    """First day that is kept: `days` whole days including today."""
    if days < 1:
        raise ValueError("retention must keep at least today")
    return today - timedelta(days=days - 1)


def expire_statements(catalog: str, now: datetime) -> list[str]:
    """expire_snapshots for every table. Also run hourly by the streaming driver: Lakekeeper
    reads all snapshots on each commit, and with ~5 000 per table its Postgres backend was
    OOM-killed at 256 MiB (2026-12-20), which failed every streaming query."""
    expire_before = (now - SNAPSHOT_GRACE).astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    return [
        f"CALL {catalog}.system.expire_snapshots(table => '{table}', "
        f"older_than => TIMESTAMP '{expire_before}', retain_last => {RETAIN_LAST_SNAPSHOTS})"
        for table in (*PARTITION_COLUMNS, *SNAPSHOT_ONLY)
    ]


def trim_statements(catalog: str, days: int, now: datetime) -> list[str]:
    keep_from = cutoff_day(now.astimezone(UTC).date(), days)
    deletes = [
        f"DELETE FROM {catalog}.{table} WHERE {column} < TIMESTAMP '{keep_from} 00:00:00'"
        for table, column in PARTITION_COLUMNS.items()
    ]
    return deletes + expire_statements(catalog, now)


def run(spark: SparkSession, catalog: str, days: int, now: datetime | None = None) -> None:
    for stmt in trim_statements(catalog, days, now or datetime.now(UTC)):
        result = spark.sql(stmt).collect()
        log.info("trim_statement", statement=stmt, result=[r.asDict() for r in result])


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=settings.lakehouse_retention_days)
    args = parser.parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-lakehouse-trim")
    try:
        run(spark, settings.iceberg_catalog, args.days)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
