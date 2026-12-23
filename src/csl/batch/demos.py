"""Iceberg demos on a throw-away copy in the `demo` namespace; live tables are only read.

    python -m csl.batch.demos time-travel          (`make demo-time-travel`)
    python -m csl.batch.demos partition-evolution  (`make demo-partition-evolution`)
    python -m csl.batch.demos schema-evolution --topic T   (part of `make drill-schema-break`)

Written as SQL statements with a comment each, so the output reads as a transcript.
"""

from __future__ import annotations

import argparse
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


def schema_evolution(spark: SparkSession, catalog: str, topic: str) -> None:
    """The stream's own decoder reads a topic with two schema versions into a table that got the
    new column with ALTER TABLE. `topic` belongs to the drill, no live table is touched."""
    from confluent_kafka.schema_registry import SchemaRegistryClient  # noqa: PLC0415

    from csl.streaming.avro import registered_schemas  # noqa: PLC0415
    from csl.streaming.bronze import decode_kafka_frame  # noqa: PLC0415

    settings = get_settings()
    table = "demo.trades_schema_evolution"
    copy_of_silver(spark, f"{catalog}.silver.trades", table)
    files = f"SELECT count(*) AS data_files, sum(record_count) AS rows FROM {table}.files"
    show(spark, "A table as it is today", files)
    show(
        spark,
        "New optional column: only metadata changes, no file is rewritten",
        f"ALTER TABLE {table} ADD COLUMN exchange STRING",
    )
    show(spark, "The same files", files)
    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    schemas = registered_schemas(registry, f"{topic}-value")
    print(f"\n-- Schema ids of {topic}: {sorted(schemas)}")
    kafka = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", topic)
        .load()
    )
    columns = ["schema_id", "decode_ok", *spark.table(table).columns]
    decode_kafka_frame(kafka, schemas, columns).createOrReplaceTempView("from_kafka")
    show(
        spark,
        "Both versions decode with the newest schema; v1 has no exchange",
        "SELECT schema_id, decode_ok, exchange, count(*) AS messages FROM from_kafka "
        "GROUP BY ALL ORDER BY schema_id",
    )
    names = ", ".join(columns[2:])
    show(
        spark,
        "Written to the evolved table",
        f"INSERT INTO {table} ({names}) SELECT {names} FROM from_kafka",
    )
    show(
        spark,
        "Rows from before the change read as NULL",
        f"SELECT exchange, count(*) AS rows FROM {table} GROUP BY exchange ORDER BY exchange",
    )
    spark.sql(f"DROP TABLE {table} PURGE")


DEMOS = {"time-travel": time_travel, "partition-evolution": partition_evolution}


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("demo", choices=[*DEMOS, "schema-evolution"])
    parser.add_argument("--topic", help="schema-evolution: topic with two schema versions")
    args = parser.parse_args(argv)
    if (args.demo == "schema-evolution") != bool(args.topic):
        parser.error("--topic belongs to schema-evolution")
    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-demo")
    try:
        if args.topic:
            schema_evolution(spark, settings.iceberg_catalog, args.topic)
        else:
            DEMOS[args.demo](spark, settings.iceberg_catalog)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
