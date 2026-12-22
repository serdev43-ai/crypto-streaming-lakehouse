"""Streaming driver: bronze (Kafka → Iceberg), silver (bronze → Iceberg) and gold (silver →
Iceberg + ClickHouse) in one JVM.

Six queries share one local-mode driver to stay inside the laptop RAM budget. Any query
failing stops the process (non-zero exit) and compose restarts it; checkpoints make the
restart resume exactly where the last committed batch ended.
"""

from __future__ import annotations

import signal
import sys
import threading
import time
from datetime import UTC, datetime
from functools import partial
from types import FrameType
from typing import TYPE_CHECKING

from confluent_kafka.schema_registry import SchemaRegistryClient
from prometheus_client import start_http_server

from csl.batch.lakehouse_trim import expire_snapshots
from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger
from csl.streaming import bronze, checkpoints, ddl, gold, metrics, silver
from csl.streaming.avro import registered_schemas
from csl.streaming.session import build_session

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)


def make_dlq_sender(settings: Settings) -> silver.DlqSender:
    """Reuse the producer's Avro Kafka sink: same envelope schema, same serializer rules."""
    from csl.producer.kafka_sink import KafkaSink  # noqa: PLC0415

    sink = KafkaSink(settings, {settings.topic_dlq: "dlq_envelope"}, client_id="spark-silver")

    def send(rows: list[dict[str, object]]) -> int:
        for row in rows:
            sink.send(settings.topic_dlq, None, dict(row))
        sink.flush(30)
        return len(rows)

    return send


def make_serving_sink(settings: Settings) -> gold.Sink | None:
    """ClickHouse writer for gold rows; None (Iceberg only) when no ClickHouse host is set."""
    if not settings.clickhouse_host:
        return None
    from csl.serving.clickhouse import ClickHouseSink  # noqa: PLC0415

    return ClickHouseSink(settings).insert_rows


def expire(spark: SparkSession, settings: Settings) -> None:
    expire_snapshots(
        spark, settings.iceberg_catalog, datetime.now(UTC), settings.spark_checkpoint_dir
    )


def bronze_ends(spark: SparkSession, table: str, before: dict[str, int]) -> dict[str, int]:
    """Next Kafka offset per partition for rows at or past `before` in a bronze table."""
    newer = " OR ".join(
        f"(kafka_partition = {int(p)} AND kafka_offset >= {int(o)})" for p, o in before.items()
    )
    rows = spark.sql(
        "SELECT kafka_partition AS p, max(kafka_offset) + 1 AS next "
        f"FROM {table} WHERE {newer} GROUP BY kafka_partition"
    ).collect()
    return {str(r["p"]): int(r["next"]) for r in rows}


def repair_checkpoints(spark: SparkSession, settings: Settings) -> None:
    """Before the queries start: undo what a disk failure does to the newest checkpoint files."""
    cat, root = settings.iceberg_catalog, settings.spark_checkpoint_dir
    for query, table in (("bronze_trades", "trades_raw"), ("bronze_quotes", "quotes_raw")):
        checkpoints.repair_torn_batch(
            root, query, partial(bronze_ends, spark, f"{cat}.bronze.{table}")
        )
    for query in checkpoints.READERS.values():
        checkpoints.repair_torn_batch(root, query)


def run(settings: Settings) -> int:
    stop = threading.Event()

    def on_signal(signum: int, _frame: FrameType | None) -> None:
        log.info("shutdown_requested", signal=signum)
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    start_http_server(settings.spark_metrics_port)
    spark = build_session(settings, "csl-streaming")
    spark.streams.addListener(metrics.make_listener())
    ddl.apply(spark)
    repair_checkpoints(spark, settings)
    if settings.snapshot_expire_interval_s:
        # Before the queries start: after downtime there may be thousands of snapshots.
        expire(spark, settings)
    next_expiry = time.monotonic() + settings.snapshot_expire_interval_s

    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    cat = settings.iceberg_catalog
    bronze_specs = [
        bronze.BronzeSpec(
            "bronze_trades",
            settings.topic_trades,
            f"{cat}.bronze.trades_raw",
            registered_schemas(registry, f"{settings.topic_trades}-value"),
        ),
        bronze.BronzeSpec(
            "bronze_quotes",
            settings.topic_quotes,
            f"{cat}.bronze.quotes_raw",
            registered_schemas(registry, f"{settings.topic_quotes}-value"),
        ),
    ]
    silver_specs = [
        silver.SilverSpec(
            "trades",
            "silver_trades",
            f"{cat}.bronze.trades_raw",
            f"{cat}.silver.trades",
            f"{cat}.silver.trades_rejected",
        ),
        silver.SilverSpec(
            "quotes",
            "silver_quotes",
            f"{cat}.bronze.quotes_raw",
            f"{cat}.silver.quotes",
            f"{cat}.silver.quotes_rejected",
        ),
    ]
    dlq = make_dlq_sender(settings)
    queries = [bronze.start(spark, settings, s) for s in bronze_specs]
    queries += [silver.start(spark, settings, s, dlq, metrics.record_silver) for s in silver_specs]
    sink = make_serving_sink(settings)
    queries += [
        gold.start(spark, settings, k, sink, metrics.record_gold) for k in ("trades", "quotes")
    ]
    log.info("queries_started", queries=[q.name for q in queries])

    exit_code = 0
    try:
        while not stop.wait(2):
            failed = [q for q in queries if not q.isActive]
            if failed:
                for q in failed:
                    log.error("query_failed", query=q.name, error=str(q.exception()))
                exit_code = 1
                break
            # On this thread; the queries keep running in their own.
            if settings.snapshot_expire_interval_s and time.monotonic() >= next_expiry:
                expire(spark, settings)
                next_expiry = time.monotonic() + settings.snapshot_expire_interval_s
    finally:
        for q in queries:
            if q.isActive:
                q.stop()  # waits for the running batch; the next start resumes after it
            metrics.ACTIVE.labels(q.name).set(0)
        spark.stop()
        log.info("stopped", exit_code=exit_code)
    return exit_code


def main() -> int:
    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    return run(settings)


if __name__ == "__main__":
    sys.exit(main())
