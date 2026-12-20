"""Prometheus metrics for the streaming queries (served on :8001).

`record_progress` takes the JSON dict Spark builds for every finished micro-batch
(StreamingQueryProgress.json), so it is testable without a JVM; the listener only forwards.
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from prometheus_client import Counter, Gauge, Histogram

INPUT_ROWS = Counter("spark_query_input_rows_total", "Rows read by the query", ["query"])
INPUT_RATE = Gauge("spark_query_input_rows_per_second", "Input rate, last batch", ["query"])
PROCESS_RATE = Gauge(
    "spark_query_processed_rows_per_second", "Processing rate, last batch", ["query"]
)
BATCH_SECONDS = Histogram(
    "spark_query_batch_duration_seconds",
    "Micro-batch wall time",
    ["query"],
    buckets=(0.5, 1, 2, 5, 10, 20, 30, 60, 120),
)
BATCHES = Counter("spark_query_batches_total", "Finished micro-batches", ["query"])
LAST_PROGRESS = Gauge(
    "spark_query_last_progress_timestamp_seconds", "When the last batch finished", ["query"]
)
WATERMARK = Gauge(
    "spark_query_watermark_timestamp_seconds",
    "Event-time watermark, if the query has one",
    ["query"],
)
DROPPED_BY_WATERMARK = Counter(
    "spark_query_rows_dropped_by_watermark_total",
    "Late rows dropped by stateful operators",
    ["query"],
)
OFFSETS_BEHIND = Gauge(
    "spark_query_kafka_offsets_behind_latest",
    "Kafka source lag after the batch (max over partitions)",
    ["query"],
)
ACTIVE = Gauge("spark_query_active", "1 while the query runs", ["query"])
TERMINATED = Counter("spark_query_terminated_total", "Query terminations", ["query", "error"])
SILVER_ROWS = Counter(
    "silver_rows_total", "Silver outcome per bronze row: valid|rejected|dlq", ["table", "outcome"]
)
GOLD_WINDOWS = Counter(
    "gold_windows_written_total", "Gold windows upserted (recomputed) per batch", ["query", "kind"]
)
GOLD_REVISIONS = Counter(
    "gold_final_window_revisions_total",
    "Final gold windows whose values changed later (late data, replays with new rows)",
    ["query"],
)
GOLD_ANOMALIES = Counter("gold_anomalies_total", "1m candles flagged as anomalous", ["query"])


def _ts(value: str | None) -> float | None:
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def record_progress(progress: dict[str, Any]) -> None:
    name = progress.get("name") or progress.get("id", "unknown")
    rows = int(progress.get("numInputRows", 0))
    INPUT_ROWS.labels(name).inc(rows)
    INPUT_RATE.labels(name).set(float(progress.get("inputRowsPerSecond") or 0.0))
    PROCESS_RATE.labels(name).set(float(progress.get("processedRowsPerSecond") or 0.0))
    duration_ms = progress.get("batchDuration") or progress.get("durationMs", {}).get(
        "triggerExecution", 0
    )
    BATCH_SECONDS.labels(name).observe(float(duration_ms) / 1000)
    BATCHES.labels(name).inc()
    finished = _ts(progress.get("timestamp"))
    if finished is not None:
        LAST_PROGRESS.labels(name).set(finished + float(duration_ms) / 1000)
    watermark = _ts(progress.get("eventTime", {}).get("watermark"))
    if watermark is not None:
        WATERMARK.labels(name).set(watermark)
    dropped = sum(
        int(op.get("numRowsDroppedByWatermark", 0)) for op in progress.get("stateOperators", [])
    )
    if dropped:
        DROPPED_BY_WATERMARK.labels(name).inc(dropped)
    for source in progress.get("sources", []):
        behind = (source.get("metrics") or {}).get("maxOffsetsBehindLatest")
        if behind is not None:
            OFFSETS_BEHIND.labels(name).set(float(behind))


def record_silver(table: str, counts: dict[str, int]) -> None:
    for outcome, n in counts.items():
        SILVER_ROWS.labels(table, outcome).inc(n)


def record_gold(query: str, counts: dict[str, int]) -> None:
    for key, n in counts.items():
        if key.startswith("windows_"):
            GOLD_WINDOWS.labels(query, key.removeprefix("windows_")).inc(n)
    GOLD_REVISIONS.labels(query).inc(counts.get("revisions", 0))
    if "anomalies" in counts:
        GOLD_ANOMALIES.labels(query).inc(counts["anomalies"])


def make_listener() -> Any:
    """StreamingQueryListener subclass, built lazily so this module imports without pyspark."""
    from pyspark.sql.streaming.listener import StreamingQueryListener  # noqa: PLC0415

    class PrometheusListener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:
            ACTIVE.labels(event.name or str(event.id)).set(1)

        def onQueryProgress(self, event: Any) -> None:
            record_progress(json.loads(event.progress.json))

        def onQueryIdle(self, event: Any) -> None:
            return None

        def onQueryTerminated(self, event: Any) -> None:
            # Terminated events carry only the id; names are tracked by the app.
            TERMINATED.labels(str(event.id), "yes" if event.exception else "no").inc()

    return PrometheusListener()
