"""Iceberg demos on a throw-away copy in the `demo` namespace; live tables are only read.

    python -m csl.batch.demos time-travel          (`make demo-time-travel`)
    python -m csl.batch.demos partition-evolution  (`make demo-partition-evolution`)

Written as SQL statements with a comment each, so the output reads as a transcript.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

from csl.common.config import get_settings
from csl.common.logging import configure_logging

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

SOURCE_ROWS = 20_000
FILES = (
    "SELECT spec_id, count(*) AS files, sum(record_count) AS rows FROM {t}.files "
    "GROUP BY spec_id ORDER BY spec_id"
)


def show(spark: SparkSession, why: str, sql: str) -> None:
    print(f"\n-- {why}\n{sql};")
    frame = spark.sql(sql)
    if frame.columns:
        frame.show(20, truncate=False)


def copy_of_silver(spark: SparkSession, source: str, table: str) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS demo")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(
        f"CREATE TABLE {table} USING iceberg PARTITIONED BY (days(trade_time)) AS "
        f"SELECT symbol, trade_id, price, qty, trade_time FROM {source} "
        f"WHERE trade_time >= current_date() LIMIT {SOURCE_ROWS}"
    )


def time_travel(spark: SparkSession, catalog: str) -> None:
    table = "demo.trades_time_travel"
    totals = "SELECT count(*) AS rows, sum(price * qty) AS notional, max(price) AS max_price FROM "
    copy_of_silver(spark, f"{catalog}.silver.trades", table)
    good = spark.sql(f"SELECT snapshot_id, committed_at FROM {table}.snapshots").collect()[0]
    show(spark, "The table as loaded", totals + table)
    show(
        spark,
        "A bad write: someone multiplies half the prices by 100",
        f"UPDATE {table} SET price = price * 100 WHERE trade_id % 2 = 0",
    )
    show(spark, "The damage is visible now", totals + table)
    show(
        spark,
        "Every commit is a snapshot",
        f"SELECT snapshot_id, committed_at, operation FROM {table}.snapshots ORDER BY 2",
    )
    show(
        spark,
        "The old version is still readable by id",
        f"{totals}{table} VERSION AS OF {good.snapshot_id}",
    )
    show(
        spark,
        "... and by time",
        f"{totals}{table} TIMESTAMP AS OF '{good.committed_at}'",
    )
    show(
        spark,
        "How many rows did the bad write change?",
        f"SELECT count(*) AS changed FROM {table} n JOIN {table} VERSION AS OF {good.snapshot_id} "
        "o ON o.symbol = n.symbol AND o.trade_id = n.trade_id WHERE o.price <> n.price",
    )
    show(
        spark,
        "Undo: point the table back at the good snapshot. No data is rewritten",
        f"CALL {catalog}.system.rollback_to_snapshot('{table}', {good.snapshot_id})",
    )
    show(spark, "Repaired", totals + table)
    spark.sql(f"DROP TABLE {table} PURGE")


def partition_evolution(spark: SparkSession, catalog: str) -> None:
    table = "demo.trades_evolution"
    copy_of_silver(spark, f"{catalog}.silver.trades", table)
    show(spark, "One partition spec so far (0 = days(trade_time))", FILES.format(t=table))
    show(
        spark,
        "Queries by symbol should read less. Changes metadata only, no file is rewritten",
        f"ALTER TABLE {catalog}.{table} ADD PARTITION FIELD bucket(8, symbol)",
    )
    show(
        spark,
        "New rows use the new spec",
        f"INSERT INTO {table} SELECT symbol, trade_id + 1000000000000, price, qty, trade_time "
        f"FROM {table}",
    )
    show(spark, "Old files keep spec 0, new files have spec 1", FILES.format(t=table))
    show(
        spark,
        "The partition value of each file",
        f"SELECT spec_id, partition, file_count, record_count FROM {table}.partitions "
        "ORDER BY spec_id, CAST(partition AS STRING)",
    )
    show(
        spark,
        "One query reads both layouts",
        f"SELECT symbol, count(*) AS rows FROM {table} WHERE symbol = 'BTCUSDT' GROUP BY symbol",
    )
    spark.sql(f"DROP TABLE {table} PURGE")


DEMOS = {"time-travel": time_travel, "partition-evolution": partition_evolution}


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1 or args[0] not in DEMOS:
        print(f"usage: python -m csl.batch.demos {{{'|'.join(DEMOS)}}}", file=sys.stderr)
        return 2
    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-demo")
    try:
        DEMOS[args[0]](spark, settings.iceberg_catalog)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
