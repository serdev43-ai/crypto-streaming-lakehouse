"""Keep the laptop lakehouse small: drop old day partitions and expire old snapshots.

Measured on 2026-12-19 (quiet Saturday traffic): bronze + silver grew about 1.9 GB/day and
~170 k objects/day in Garage, which is more than this laptop's disk can hold for long. `make
lakehouse-trim` keeps `LAKEHOUSE_RETENTION_DAYS` whole days; compaction and orphan files are
`csl.batch.maintenance`.

Why these statements:
- The DELETE predicate is on the partition source column and aligned to midnight UTC, so
  Iceberg drops whole `days(...)` partitions as a metadata-only delete and rewrites no files.
- Expiring snapshots is what actually frees the bytes (hard delete profile in Lakekeeper, ADR
  0006). It keeps snapshots from the last hour, because the silver stream reads bronze
  snapshots incrementally and must not lose one it has not consumed yet. The silver read skips
  delete snapshots (`streaming-skip-delete-snapshots`), so the DELETE does not break it.

CLI: python -m csl.batch.lakehouse_trim [--days N]   (`make lakehouse-trim`)
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from csl.common.config import get_settings
from csl.common.logging import configure_logging, get_logger
from csl.streaming.checkpoints import READERS, resume_snapshots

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
    "bronze.trades_dump": "dump_date",
}
# Gold is small (~22 k candle rows a day) and is what dashboards read: its partitions are kept,
# only its old snapshots are expired (each 30 s MERGE adds one).
STREAMED_GOLD = ("gold.ohlcv_1m", "gold.ohlcv_5m", "gold.spread_1m", "gold.anomalies_1m")
SNAPSHOT_ONLY = (
    *STREAMED_GOLD,
    "gold.reconciliation_daily",
    "gold.dq_results",
    "bronze._backfill_manifest",
)
SNAPSHOT_GRACE = timedelta(hours=1)
RETAIN_LAST_SNAPSHOTS = 5


def cutoff_day(today: date, days: int) -> date:
    """First day that is kept: `days` whole days including today."""
    if days < 1:
        raise ValueError("retention must keep at least today")
    return today - timedelta(days=days - 1)


def expire_snapshots(
    spark: SparkSession, catalog: str, now: datetime, checkpoint_dir: str
) -> list[str]:
    """Expire old snapshots of every table; returns the tables that failed.

    Also run hourly by the streaming driver: Lakekeeper reads all snapshots on each commit, and
    with ~5 000 per table its Postgres backend was OOM-killed at 256 MiB (2026-12-20).

    Uses Iceberg's Java API, not `CALL system.expire_snapshots`. The procedure compares the
    complete file lists before and after as Spark jobs; at 49 000 files per bronze table that
    exhausted the driver heap and took the streaming queries down (2026-12-22, ADR 0011). The
    API reads only the manifests of the snapshots it removes.

    A snapshot that a stopped streaming query will resume from is kept however old it is."""
    grace_ms = int((now - SNAPSHOT_GRACE).timestamp() * 1000)
    failed = []
    for table in (*PARTITION_COLUMNS, *SNAPSHOT_ONLY):
        try:
            handle = java_table(spark, f"{catalog}.{table}")
            older_than_ms = min(
                [grace_ms, *resume_times(handle, resume_snapshots(checkpoint_dir, READERS[table]))]
                if table in READERS
                else [grace_ms]
            )
            (
                handle.expireSnapshots()
                .expireOlderThan(older_than_ms)
                .retainLast(RETAIN_LAST_SNAPSHOTS)
                .commit()
            )
        except Exception as exc:  # one conflicting commit must not stop the others or ingestion
            log.warning("expire_snapshots_failed", table=table, error=str(exc)[:500])
            failed.append(table)
    log.info("snapshots_expired", catalog=catalog, failed=failed)
    return failed


def resume_times(handle: Any, snapshot_ids: set[int]) -> list[int]:
    """Commit times (ms) of those snapshots; expiry removes only what is strictly older."""
    found = [handle.snapshot(snapshot_id) for snapshot_id in sorted(snapshot_ids)]
    return [int(s.timestampMillis()) for s in found if s is not None]


def java_table(spark: SparkSession, name: str) -> Any:
    """The Iceberg `Table` object behind a Spark table (no PySpark API exposes it)."""
    util = spark._jvm.org.apache.iceberg.spark.Spark3Util  # type: ignore[union-attr]
    return util.loadIcebergTable(spark._jsparkSession, name)


def delete_statements(catalog: str, days: int, now: datetime) -> list[str]:
    keep_from = cutoff_day(now.astimezone(UTC).date(), days)
    return [
        f"DELETE FROM {catalog}.{table} WHERE {column} < TIMESTAMP '{keep_from} 00:00:00'"
        for table, column in PARTITION_COLUMNS.items()
    ]


def run(
    spark: SparkSession,
    catalog: str,
    days: int,
    checkpoint_dir: str,
    now: datetime | None = None,
) -> None:
    now = now or datetime.now(UTC)
    for stmt in delete_statements(catalog, days, now):
        spark.sql(stmt).collect()
        log.info("trim_statement", statement=stmt)
    # After the deletes, so the bytes of earlier deletes are freed as well.
    expire_snapshots(spark, catalog, now, checkpoint_dir)


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--days", type=int, default=settings.lakehouse_retention_days)
    args = parser.parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-lakehouse-trim")
    try:
        run(spark, settings.iceberg_catalog, args.days, settings.spark_checkpoint_dir)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
