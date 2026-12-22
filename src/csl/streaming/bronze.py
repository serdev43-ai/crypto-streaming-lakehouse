"""Kafka → bronze: every record, decoded where possible, appended to Iceberg exactly once.

Exactly-once comes from two pieces working together: Kafka offsets live only in the Spark
checkpoint, and the Iceberg sink commits each micro-batch atomically and records the batch id,
so a batch replayed after a crash is recognised and skipped.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from csl.common.config import Settings
from csl.streaming.avro import decode_columns, required_field

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery


@dataclass(frozen=True)
class BronzeSpec:
    name: str  # query name, also the checkpoint sub-directory
    topic: str
    table: str
    schemas: dict[int, str]  # schema id → Avro JSON, from the registry


def decode_kafka_frame(
    kafka_df: DataFrame, schemas: dict[int, str], columns: list[str]
) -> DataFrame:
    """Kafka source rows → bronze rows, selected in the table's column order."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    schema_id, decoded = decode_columns(F.col("value"), schemas)
    key = required_field(schemas[max(schemas)])
    df = kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string").alias("kafka_key"),
        schema_id.alias("schema_id"),
        decoded.alias("d"),
        F.col("value"),
    )
    df = (
        df.withColumn("decode_ok", F.col("d").isNotNull() & F.col(f"d.{key}").isNotNull())
        # Raw bytes only for failures: decoded rows are fully represented by their columns.
        .withColumn("raw_value", F.when(~F.col("decode_ok"), F.col("value")))
        .withColumn("bronze_ingested_at", F.current_timestamp())
    )
    payload_fields = set(df.select("d.*").columns)
    return df.select(
        *[F.col(f"d.{c}").alias(c) if c in payload_fields else F.col(c) for c in columns]
    )


def kafka_stream(spark: SparkSession, settings: Settings, topic: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", str(settings.spark_max_offsets_per_trigger))
        .option("failOnDataLoss", str(settings.spark_fail_on_data_loss).lower())
        .load()
    )


def start(spark: SparkSession, settings: Settings, spec: BronzeSpec) -> StreamingQuery:
    columns = spark.table(spec.table).columns
    frame = decode_kafka_frame(kafka_stream(spark, settings, spec.topic), spec.schemas, columns)
    return (
        # One file per commit and day instead of one per Kafka partition: a 10 s batch is well
        # under 1 MB, and 49 000 files of ~8 KB per table broke snapshot expiry (ADR 0011).
        frame.coalesce(1)
        .writeStream.format("iceberg")
        .queryName(spec.name)
        .outputMode("append")
        .trigger(processingTime=f"{settings.spark_trigger_seconds} seconds")
        .option("checkpointLocation", f"{settings.spark_checkpoint_dir}/{spec.name}")
        # Rows arrive in Kafka order, not partition order; fanout writes without a sort.
        .option("fanout-enabled", "true")
        .toTable(spec.table)
    )
