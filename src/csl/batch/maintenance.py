"""Iceberg maintenance: compact small files, rewrite manifests, expire snapshots, find orphans.

Every 10 s micro-batch commits at least one tiny file per table, so a day of streaming leaves
thousands of files of a few KB. Reads then spend their time opening files, and every metadata
operation has to hold the whole file list in memory (ADR 0011).

- Bronze is bin-packed: it is read in commit order, so its row order does not matter.
- Silver is rewritten with the table's sort order (symbol, id). The dedup MERGE and per-symbol
  reads skip files by their symbol range, which plain bin-packing would widen.
- Gold: finished days only. The stream rewrites today's gold files every 30 s with MERGE and
  the two would conflict; appends to bronze and silver do not conflict with a rewrite.

The rewrite commits `replace` snapshots, which Iceberg's streaming reader skips, so the silver
and gold queries do not see compacted rows again (tests/spark/test_maintenance.py).

CLI: python -m csl.batch.maintenance [--tables a,b] [--delete-orphans]   (`make maintain`)
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Gauge

from csl.batch.lakehouse_trim import (
    PARTITION_COLUMNS,
    SNAPSHOT_ONLY,
    STREAMED_GOLD,
    expire_snapshots,
)
from csl.common.config import get_settings
from csl.common.logging import configure_logging, get_logger
from csl.common.pushgateway import push
from csl.streaming.gold import merge_with_retry

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

TABLES = (*PARTITION_COLUMNS, *SNAPSHOT_ONLY)
SORTED = ("silver.trades", "silver.quotes")
TARGET_FILE_BYTES = 128 * 1024 * 1024
# Iceberg's own default. Younger unreferenced files may belong to a commit still in progress.
ORPHAN_AGE = timedelta(days=3)

REWRITE_OPTIONS = {
    "target-file-size-bytes": str(TARGET_FILE_BYTES),
    "min-input-files": "5",
    # One group at a time, committed as it finishes: bounded memory next to the streaming
    # driver, and an interrupted run keeps what it has done.
    "max-concurrent-file-group-rewrites": "1",
    "max-file-group-size-bytes": str(2 * TARGET_FILE_BYTES),
    "partial-progress.enabled": "true",
}


@dataclass(frozen=True)
class FileStats:
    files: int
    bytes: int

    @property
    def avg_kb(self) -> float:
        return self.bytes / self.files / 1024 if self.files else 0.0


def rewrite_statement(catalog: str, table: str, now: datetime) -> str:
    options = ", ".join(f"'{k}', '{v}'" for k, v in REWRITE_OPTIONS.items())
    args = [f"table => '{table}'", f"options => map({options})"]
    if table in SORTED:
        args.append("strategy => 'sort'")
    if table in STREAMED_GOLD:
        today = now.astimezone(UTC).date()
        args.append(f"where => \"window_start < TIMESTAMP '{today} 00:00:00'\"")
    return f"CALL {catalog}.system.rewrite_data_files({', '.join(args)})"


def orphan_statement(catalog: str, table: str, now: datetime, delete: bool) -> str:
    """`prefix_listing` lists through Iceberg's S3FileIO; the default needs Hadoop's S3
    filesystem, which this image does not have."""
    older = (now - ORPHAN_AGE).astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    return (
        f"CALL {catalog}.system.remove_orphan_files(table => '{table}', "
        f"older_than => TIMESTAMP '{older}', dry_run => {str(not delete).lower()}, "
        "prefix_listing => true)"
    )


def file_stats(spark: SparkSession, table: str) -> FileStats:
    """Totals from the current snapshot's summary: one metadata row, no scan of the file list."""
    rows = spark.sql(
        "SELECT s.summary['total-data-files'] AS files, s.summary['total-files-size'] AS bytes "
        f"FROM {table}.snapshots s JOIN {table}.refs r "
        "ON r.name = 'main' AND r.snapshot_id = s.snapshot_id"
    ).collect()
    if not rows:
        return FileStats(0, 0)
    return FileStats(int(rows[0]["files"] or 0), int(rows[0]["bytes"] or 0))


def publish(spark: SparkSession, catalog: str, stats: dict[str, FileStats], url: str) -> None:
    """Small files and snapshots are what stopped the driver and the catalog before (ADR 0011),
    so their number is on the dashboard."""
    registry = CollectorRegistry()
    files = Gauge("iceberg_table_data_files", "Data files", ["table"], registry=registry)
    size = Gauge("iceberg_table_bytes", "Size of the data files", ["table"], registry=registry)
    snapshots = Gauge("iceberg_table_snapshots", "Snapshots kept", ["table"], registry=registry)
    for table, s in stats.items():
        files.labels(table).set(s.files)
        size.labels(table).set(s.bytes)
        snapshots.labels(table).set(spark.table(f"{catalog}.{table}.snapshots").count())
    push(url, "csl_maintenance", registry)


def compact(spark: SparkSession, catalog: str, table: str, now: datetime) -> None:
    result = spark.sql(rewrite_statement(catalog, table, now)).collect()
    log.info("rewrite_data_files", table=table, result=[r.asDict() for r in result])
    # A streaming commit in between may merge the manifests this call wants to replace, and Iceberg
    # then rejects it (seen 2026-12-22 16:10 on silver.trades). It wrote nothing, so run it again.
    merge_with_retry(spark, f"CALL {catalog}.system.rewrite_manifests(table => '{table}')")


def report(before: dict[str, FileStats], after: dict[str, FileStats]) -> str:
    head = f"{'table':<24}{'files before':>13}{'avg KB':>10}{'files after':>13}{'avg KB':>10}"
    lines = [head]
    for table, b in before.items():
        a = after[table]
        lines.append(f"{table:<24}{b.files:>13,}{b.avg_kb:>10,.1f}{a.files:>13,}{a.avg_kb:>10,.1f}")
    return "\n".join(lines)


def run(
    spark: SparkSession,
    catalog: str,
    checkpoint_dir: str,
    tables: Sequence[str] = TABLES,
    now: datetime | None = None,
    pushgateway_url: str = "",
) -> tuple[str, list[str]]:
    """Compact and expire. Returns the before/after report and the tables that failed."""
    now = now or datetime.now(UTC)
    before = {t: file_stats(spark, f"{catalog}.{t}") for t in tables}
    failed = []
    for table in tables:
        if not before[table].files:
            continue
        try:
            compact(spark, catalog, table, now)
        except Exception as exc:  # keep going: the other tables still need it
            log.error("compaction_failed", table=table, error=str(exc)[:500])
            failed.append(table)
    failed += [f"expire {t}" for t in expire_snapshots(spark, catalog, now, checkpoint_dir)]
    after = {t: file_stats(spark, f"{catalog}.{t}") for t in tables}
    if pushgateway_url:
        publish(spark, catalog, after, pushgateway_url)
    return report(before, after), failed


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tables", type=lambda v: tuple(v.split(",")), default=TABLES)
    parser.add_argument("--orphans", action="store_true", help="list orphan files (dry run)")
    parser.add_argument("--delete-orphans", action="store_true", help="delete orphan files")
    args = parser.parse_args(argv)
    unknown = set(args.tables) - set(TABLES)
    if unknown:
        parser.error(f"unknown tables: {', '.join(sorted(unknown))}")
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-maintenance")
    now = datetime.now(UTC)
    try:
        text, failed = run(
            spark,
            settings.iceberg_catalog,
            settings.spark_checkpoint_dir,
            args.tables,
            now,
            # A partial run would replace the whole group with only its tables.
            settings.pushgateway_url if tuple(args.tables) == TABLES else "",
        )
        print(f"iceberg maintenance {now:%Y-%m-%d %H:%M} UTC\n{text}")
        if args.orphans or args.delete_orphans:
            for table in args.tables:
                stmt = orphan_statement(settings.iceberg_catalog, table, now, args.delete_orphans)
                found = spark.sql(stmt).count()
                action = "deleted" if args.delete_orphans else "found (dry run)"
                print(f"orphan files older than 3 days, {table}: {found} {action}")
        if failed:
            print(f"FAILED: {', '.join(failed)}")
    finally:
        spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
