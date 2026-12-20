"""Bronze → silver: validate, enrich, and insert each natural key at most once.

Silver reads bronze incrementally (Iceberg streaming source), not Kafka: Kafka keeps only
hours of data here (ADR 0005), while bronze keeps everything, so silver can always be rebuilt
from bronze (ADR 0007).

Each micro-batch runs in `foreachBatch`:
1. undecodable bronze rows → Kafka DLQ (stage=spark), at least once;
2. rows breaking a DQ rule → silver.*_rejected (MERGE on the bronze key, so replays are no-ops);
3. valid rows → deduplicated within the batch → MERGE ... WHEN NOT MATCHED THEN INSERT.

A replayed batch (crash between the MERGE commit and the checkpoint commit) therefore
inserts nothing new. The MERGE's ON clause also bounds the target's time column to the batch's
range so Iceberg reads only the files that can hold a match.
"""

from __future__ import annotations

import base64
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from csl.common.config import Settings
from csl.common.logging import get_logger
from csl.quality.rules import quote_reject_reason, trade_reject_reason

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

log = get_logger(__name__)

# Rows collected per batch for the DLQ; decode failures are rare, a flood means a bug upstream
# and the rest stay queryable in bronze (decode_ok = false).
MAX_DLQ_PER_BATCH = 1000

DlqSender = Callable[[list[dict[str, Any]]], int]


@dataclass(frozen=True)
class SilverSpec:
    kind: str  # trades | quotes
    name: str
    source: str  # bronze table
    target: str
    rejected: str


def enrich_trades(df: DataFrame, late_threshold_s: int) -> DataFrame:
    """Valid bronze trades → silver.trades columns."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    late_ms = F.unix_millis("ingest_ts") - F.unix_millis("trade_time")
    return df.select(
        "symbol",
        "trade_id",
        "price",
        "qty",
        # Exact: DQ caps both at 10 integer digits, so the product fits DECIMAL(37,16).
        (F.col("price").cast("decimal(18,8)") * F.col("qty").cast("decimal(18,8)"))
        .cast("decimal(38,16)")
        .alias("quote_qty"),
        F.when(F.col("buyer_is_maker"), F.lit("sell")).otherwise(F.lit("buy")).alias("side"),
        "buyer_is_maker",
        "trade_time",
        "event_time",
        "ingest_ts",
        (late_ms > F.lit(late_threshold_s * 1000)).alias("is_late"),
        "source",
        "producer_id",
        "kafka_partition",
        "kafka_offset",
        F.current_timestamp().alias("silver_loaded_at"),
    )


def enrich_quotes(df: DataFrame) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: PLC0415

    mid = ((F.col("bid_px") + F.col("ask_px")) / F.lit(2)).cast("decimal(31,10)")
    spread = (F.col("ask_px") - F.col("bid_px")).cast("decimal(29,8)")
    return df.select(
        "symbol",
        "update_id",
        "bid_px",
        "bid_qty",
        "ask_px",
        "ask_qty",
        mid.alias("mid"),
        spread.alias("spread"),
        # Multiply before dividing: decimal division keeps at least 6 fractional digits of
        # the quotient, and spread/mid is ~1e-7, so dividing first rounds it to almost 0.
        (spread * F.lit(10_000) / mid).cast("decimal(18,6)").alias("spread_bps"),
        "ingest_ts",
        "producer_id",
        "kafka_partition",
        "kafka_offset",
        F.current_timestamp().alias("silver_loaded_at"),
    )


def _rejected_frame(df: DataFrame, spec: SilverSpec) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: PLC0415

    keep = (
        ["symbol", "trade_id", "price", "qty", "trade_time", "ingest_ts"]
        if spec.kind == "trades"
        else ["symbol", "update_id", "bid_px", "ask_px", "ingest_ts"]
    )
    return df.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        *keep,
        "reject_reason",
        F.current_timestamp().alias("rejected_at"),
    )


def dlq_rows(failed: DataFrame, limit: int = MAX_DLQ_PER_BATCH) -> list[dict[str, Any]]:
    """Undecodable bronze rows → DLQ envelope dicts (same shape the producer sends)."""
    from csl.producer.router import dlq_record  # noqa: PLC0415

    now_ms = int(time.time() * 1000)
    out = []
    for row in (
        failed.select("kafka_topic", "kafka_partition", "kafka_offset", "schema_id", "raw_value")
        .limit(limit)
        .collect()
    ):
        message = (
            f"undecodable Confluent Avro record at {row.kafka_topic}/{row.kafka_partition}"
            f"@{row.kafka_offset} (schema_id={row.schema_id})"
        )
        out.append(
            dlq_record(
                # Always base64: a Kafka value is binary even when its bytes happen to be UTF-8.
                "base64:" + base64.b64encode(bytes(row.raw_value or b"")).decode("ascii"),
                "avro_decode",
                message,
                row.kafka_topic,
                now_ms,
                stage="spark",
            )
        )
    return out


def _merge(spark: SparkSession, source: DataFrame, target: str, on: str, view: str) -> None:
    source.createOrReplaceTempView(view)
    spark.sql(f"MERGE INTO {target} t USING {view} s ON {on} WHEN NOT MATCHED THEN INSERT *")


def process_batch(
    batch: DataFrame,
    batch_id: int,
    spec: SilverSpec,
    settings: Settings,
    dlq: DlqSender | None = None,
) -> dict[str, int]:
    """One micro-batch of bronze rows → silver. Returns row counts per outcome."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    spark = batch.sparkSession
    batch = batch.persist()
    try:
        failed = batch.where(~F.col("decode_ok"))
        decoded = batch.where(F.col("decode_ok"))
        n_failed = failed.count()
        if n_failed and dlq is not None:
            dlq(dlq_rows(failed))

        if spec.kind == "trades":
            reason = trade_reject_reason(settings.symbols, settings.dq_max_trade_age_s)
            key = ["symbol", "trade_id"]
        else:
            reason = quote_reject_reason(settings.symbols)
            key = ["symbol", "update_id"]
        checked = decoded.withColumn("reject_reason", reason)

        rejected = _rejected_frame(checked.where(F.col("reject_reason").isNotNull()), spec)
        n_rejected = rejected.count()
        if n_rejected:
            _merge(
                spark,
                rejected,
                spec.rejected,
                "t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition "
                "AND t.kafka_offset = s.kafka_offset",
                f"{spec.name}_rejected_src",
            )

        valid = checked.where(F.col("reject_reason").isNull()).dropDuplicates(key)
        if spec.kind == "trades":
            clean = enrich_trades(valid, settings.late_threshold_s)
            time_col, slack_us = "trade_time", 0  # same trade ⇒ same exchange trade_time
        else:
            clean = enrich_quotes(valid)
            # Quotes carry only our ingest time, which differs between deliveries of the same
            # update; look back a fixed window for an earlier copy (ADR 0007).
            time_col, slack_us = "ingest_ts", settings.quote_dedup_window_s * 1_000_000
        clean = clean.persist()
        bounds = clean.agg(
            F.count(F.lit(1)).alias("n"),
            F.min(F.unix_micros(time_col)).alias("lo"),
            F.max(F.unix_micros(time_col)).alias("hi"),
        ).first()
        n_valid = int(bounds["n"]) if bounds is not None else 0
        if bounds is not None and n_valid:
            on = " AND ".join(f"t.{k} = s.{k}" for k in key)
            on += (
                f" AND t.{time_col} BETWEEN timestamp_micros({int(bounds['lo']) - slack_us})"
                f" AND timestamp_micros({int(bounds['hi'])})"
            )
            _merge(spark, clean, spec.target, on, f"{spec.name}_src")
        clean.unpersist()
    finally:
        batch.unpersist()
    counts = {"valid": n_valid, "rejected": n_rejected, "dlq": n_failed}
    log.info("silver_batch", query=spec.name, batch_id=batch_id, **counts)
    return counts


def incremental_stream(
    spark: SparkSession, table: str, max_rows_per_batch: int | None = None
) -> DataFrame:
    """Incremental read of an append-only table (bronze for silver, silver for gold).

    Maintenance snapshots (compaction, expiry, trimming old partitions) add no new rows and
    are skipped, not treated as errors. `max_rows_per_batch` caps a micro-batch, which matters
    when a query starts on a table that already holds millions of rows."""
    reader = (
        spark.readStream.format("iceberg")
        .option("streaming-skip-delete-snapshots", "true")
        .option("streaming-skip-overwrite-snapshots", "true")
    )
    if max_rows_per_batch is not None:
        reader = reader.option("streaming-max-rows-per-micro-batch", str(max_rows_per_batch))
    return reader.load(table)


def start(
    spark: SparkSession,
    settings: Settings,
    spec: SilverSpec,
    dlq: DlqSender | None,
    on_batch: Callable[[str, dict[str, int]], None] | None = None,
) -> StreamingQuery:
    def handle(batch: DataFrame, batch_id: int) -> None:
        counts = process_batch(batch, batch_id, spec, settings, dlq)
        if on_batch is not None:
            on_batch(spec.target, counts)

    return (
        incremental_stream(spark, spec.source)
        .writeStream.queryName(spec.name)
        .trigger(processingTime=f"{settings.spark_trigger_seconds} seconds")
        .option("checkpointLocation", f"{settings.spark_checkpoint_dir}/{spec.name}")
        .foreachBatch(handle)
        .start()
    )
