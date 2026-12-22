"""Re-read a time range of trades from Kafka and push it through the normal pipeline again.

Use it after a bug in the silver code, or when silver or gold lost rows that Kafka still has. The
functions are the streaming ones (`decode_kafka_frame`, `process_batch`, `reaggregate`), so a
replay gives the same rows the stream would. Both writes are MERGEs on the natural key: replaying
twice changes nothing, which the job proves by printing counts and checksums before and after.

Bronze is not written by default: it already has these records. If bronze itself lost data, run
with --to-bronze. That only restores bronze (MERGE on topic, partition, offset); the running
stream then carries the restored rows to silver and gold.

Quotes cannot be replayed: they have no exchange timestamp and silver only deduplicates them
within a short window (ADR 0007).

CLI: python -m csl.batch.replay_offsets --from 2026-12-22T08:00 --to 2026-12-22T08:10
     (`make replay FROM=... TO=...`)
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from csl.batch import guard
from csl.batch.reaggregate_late import parse_time, reaggregate
from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger
from csl.streaming import bronze, gold, silver

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

CHUNK = timedelta(minutes=30)  # one micro-batch-sized piece at a time keeps the heap small

KafkaReader = Callable[[datetime, datetime], "DataFrame"]


@dataclass(frozen=True)
class Fingerprint:
    """Row count plus an order-independent checksum of the business columns."""

    rows: int
    checksum: int

    def __str__(self) -> str:
        return f"{self.rows:,} rows, checksum {self.checksum & (2**64 - 1):016x}"


def fingerprint(
    spark: SparkSession, table: str, columns: list[str], time_col: str, lo_us: int, hi_us: int
) -> Fingerprint:
    from pyspark.sql import functions as F  # noqa: PLC0415

    row = (
        spark.table(table)
        .where(
            F.col(time_col).between(
                F.timestamp_micros(F.lit(lo_us)), F.timestamp_micros(F.lit(hi_us))
            )
        )
        .agg(F.count(F.lit(1)).alias("n"), F.sum(F.xxhash64(*columns).cast("decimal(38,0)")))
        .first()
    )
    # A sum, not XOR: XOR cancels out exactly the duplicate rows this is meant to notice.
    return Fingerprint(0, 0) if row is None else Fingerprint(int(row[0]), int(row[1] or 0))


SILVER_COLUMNS = ["symbol", "trade_id", "price", "qty", "trade_time", "side", "source"]
GOLD_COLUMNS = ["symbol", "window_start", *gold.OHLCV_VALUES]


def kafka_reader(spark: SparkSession, settings: Settings, topic: str) -> KafkaReader:
    def read(start: datetime, end: datetime) -> DataFrame:
        return (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
            .option("subscribe", topic)
            .option("startingTimestamp", str(int(start.timestamp() * 1000)))
            .option("endingTimestamp", str(int(end.timestamp() * 1000)))
            # A partition without a record after `start` (p1 is always empty) has no offset for
            # it; the default strategy "error" would fail the whole job.
            .option("startingOffsetsByTimestampStrategy", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

    return read


def restore_bronze(spark: SparkSession, decoded: DataFrame, table: str) -> None:
    view = "bronze_replay_src"
    decoded.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {table} t USING {view} s ON t.kafka_topic = s.kafka_topic "
        "AND t.kafka_partition = s.kafka_partition AND t.kafka_offset = s.kafka_offset "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def replay(
    spark: SparkSession,
    settings: Settings,
    read: KafkaReader,
    schemas: dict[int, str],
    start: datetime,
    end: datetime,
    sink: gold.Sink | None = None,
    to_bronze: bool = False,
) -> dict[str, int]:
    """Kafka records with timestamps in [start, end) → silver and gold. Returns row totals."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    cat = settings.iceberg_catalog
    bronze_table = f"{cat}.bronze.trades_raw"
    spec = silver.SilverSpec(
        "trades",
        "replay_trades",
        bronze_table,
        f"{cat}.silver.trades",
        f"{cat}.silver.trades_rejected",
    )
    guard.check_behind(end, guard.stream_position(spark, spec.target))
    columns = spark.table(bronze_table).columns
    totals = {"read": 0, "valid": 0, "rejected": 0, "undecodable": 0}
    lo_us: int | None = None
    hi_us = 0
    at, step = start, 0
    while at < end:
        until = min(at + CHUNK, end)
        decoded = bronze.decode_kafka_frame(read(at, until), schemas, columns).persist()
        row = decoded.agg(
            F.count(F.lit(1)).alias("n"),
            F.min(F.unix_micros("trade_time")).alias("lo"),
            F.max(F.unix_micros("trade_time")).alias("hi"),
        ).first()
        if row is not None and row["n"]:
            totals["read"] += int(row["n"])
            if to_bronze:
                restore_bronze(spark, decoded, bronze_table)
            else:
                # No DLQ: the stream already reported undecodable records of this range.
                counts = silver.process_batch(decoded, step, spec, settings, dlq=None)
                totals["valid"] += counts["valid"]
                totals["rejected"] += counts["rejected"]
                totals["undecodable"] += counts["dlq"]
            if row["lo"] is not None:
                lo_us = int(row["lo"]) if lo_us is None else min(lo_us, int(row["lo"]))
                hi_us = max(hi_us, int(row["hi"]))
        decoded.unpersist()
        at, step = until, step + 1
    if lo_us is not None and not to_bronze:
        # Whole minutes around the replayed trades; the end is exclusive.
        first = datetime.fromtimestamp(gold.floor_us(lo_us, 60) / gold.US, UTC)
        last = datetime.fromtimestamp(gold.floor_us(hi_us, 60) / gold.US + 60, UTC)
        reaggregate(spark, settings, first, last, sink, quotes=False)
    return totals


def state(
    spark: SparkSession, settings: Settings, start: datetime, end: datetime
) -> dict[str, Fingerprint]:
    cat = settings.iceberg_catalog
    lo, hi = int(start.timestamp() * gold.US), int(end.timestamp() * gold.US) - 1
    return {
        "silver.trades": fingerprint(
            spark, f"{cat}.silver.trades", SILVER_COLUMNS, "trade_time", lo, hi
        ),
        "gold.ohlcv_1m": fingerprint(
            spark, f"{cat}.gold.ohlcv_1m", GOLD_COLUMNS, "window_start", lo, hi
        ),
        "gold.ohlcv_5m": fingerprint(
            spark, f"{cat}.gold.ohlcv_5m", GOLD_COLUMNS, "window_start", lo, hi
        ),
    }


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka.schema_registry import SchemaRegistryClient  # noqa: PLC0415

    from csl.streaming.app import make_serving_sink  # noqa: PLC0415
    from csl.streaming.avro import registered_schemas  # noqa: PLC0415
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", type=parse_time, required=True)
    parser.add_argument("--to", dest="end", type=parse_time, required=True)
    parser.add_argument("--topic", default=settings.topic_trades)
    parser.add_argument("--to-bronze", action="store_true", help="restore bronze only")
    args = parser.parse_args(argv)
    if args.topic != settings.topic_trades:
        parser.error(
            f"only {settings.topic_trades} can be replayed: other topics have no key that makes a "
            "second pass idempotent (quotes carry no exchange timestamp, ADR 0007)"
        )
    if args.end <= args.start:
        parser.error("--to must be after --from")
    configure_logging(settings.log_level, json=settings.log_json)
    schemas = registered_schemas(
        SchemaRegistryClient({"url": settings.schema_registry_url}), f"{args.topic}-value"
    )
    spark = build_session(settings, "csl-replay")
    try:
        before = state(spark, settings, args.start, args.end)
        totals = replay(
            spark,
            settings,
            kafka_reader(spark, settings, args.topic),
            schemas,
            args.start,
            args.end,
            None if args.to_bronze else make_serving_sink(settings),
            args.to_bronze,
        )
        after = state(spark, settings, args.start, args.end)
    except guard.TooCloseToStreamError as exc:
        print(f"refused: {exc}")
        return 2
    finally:
        spark.stop()
    print(f"replay {args.topic} {args.start:%Y-%m-%d %H:%M} .. {args.end:%H:%M} UTC: {totals}")
    for table, old in before.items():
        same = "unchanged" if after[table] == old else "CHANGED"
        print(f"{table:<16} before {old} | after {after[table]} | {same}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
