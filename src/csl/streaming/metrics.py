"""Prometheus metrics for the streaming queries (served on :8001).

`record_progress` takes the JSON dict Spark builds for every finished micro-batch
(StreamingQueryProgress.json), so it is testable without a JVM; the listener only forwards.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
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
    "spark_query_last_progress_timestamp_seconds",
    "When the last batch finished or the query last found nothing to read",
    ["query"],
)
# Spark commits no consumer-group offsets. Exporting the position, not a lag, lets Prometheus
# subtract it from the broker's own end offset: that lag keeps growing when a query hangs, while a
# lag computed here would freeze at its last value.
KAFKA_NEXT_OFFSET = Gauge(
    "spark_query_kafka_next_offset",
    "Next Kafka offset the query will read",
    ["query", "topic", "partition"],
)
# The queries keep no state, so Spark has no watermark of its own; gold computes one (ADR 0008).
GOLD_WATERMARK = Gauge(
    "gold_watermark_timestamp_seconds",
    "Event time up to which gold windows are final",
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


def _kafka_offsets(end: Any) -> Iterator[tuple[str, str, int]]:
    """Kafka's endOffset is {topic: {partition: offset}}; an Iceberg source reports a flat
    object ({"snapshot_id": …, "position": …}), which yields nothing here."""
    if isinstance(end, str):
        end = json.loads(end)
    if not isinstance(end, dict):
        return
    for topic, partitions in end.items():
        if isinstance(partitions, dict):
            for partition, offset in partitions.items():
                yield topic, partition, int(offset)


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
    for source in progress.get("sources", []):
        for topic, partition, offset in _kafka_offsets(source.get("endOffset")):
            KAFKA_NEXT_OFFSET.labels(name, topic, partition).set(offset)


def record_idle(name: str, timestamp: str) -> None:
    """A query without new data sends no progress. It is alive all the same: without this a
    stopped producer would also look like six dead queries (alert StreamingQueryDown)."""
    checked = _ts(timestamp)
    if checked is not None:
        LAST_PROGRESS.labels(name).set(checked)


def record_silver(table: str, counts: dict[str, int]) -> None:
    for outcome, n in counts.items():
        SILVER_ROWS.labels(table, outcome).inc(n)


def record_gold(query: str, counts: dict[str, int]) -> None:
    for key, n in counts.items():
        if key.startswith("windows_"):
            GOLD_WINDOWS.labels(query, key.removeprefix("windows_")).inc(n)
    if "watermark_us" in counts:  # absent when the batch had no rows
        GOLD_WATERMARK.labels(query).set(counts["watermark_us"] / 1_000_000)
    GOLD_REVISIONS.labels(query).inc(counts.get("revisions", 0))
    if "anomalies" in counts:
        GOLD_ANOMALIES.labels(query).inc(counts["anomalies"])


def make_listener() -> Any:
    """StreamingQueryListener subclass, built lazily so this module imports without pyspark."""
    from pyspark.sql.streaming.listener import StreamingQueryListener  # noqa: PLC0415

    class PrometheusListener(StreamingQueryListener):
        def __init__(self) -> None:
            # Only "started" and "progress" events carry the query name.
            self.names: dict[str, str] = {}

        def onQueryStarted(self, event: Any) -> None:
            name = event.name or str(event.id)
            self.names[str(event.id)] = name
            ACTIVE.labels(name).set(1)

        def onQueryProgress(self, event: Any) -> None:
            record_progress(json.loads(event.progress.json))

        def onQueryIdle(self, event: Any) -> None:
            record_idle(self.names.get(str(event.id), str(event.id)), event.timestamp)

        def onQueryTerminated(self, event: Any) -> None:
            name = self.names.get(str(event.id), str(event.id))
            TERMINATED.labels(name, "yes" if event.exception else "no").inc()

    return PrometheusListener()
