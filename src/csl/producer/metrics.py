"""Prometheus metrics of the producer (catalogued in docs/metrics.md from Phase 6)."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

MESSAGES_RECEIVED = Counter(
    "producer_messages_received_total",
    "WebSocket frames parsed successfully, before dedup.",
    ["stream", "symbol"],
)
MESSAGES_SENT = Counter(
    "producer_messages_sent_total",
    "Records acknowledged by Kafka (delivery callback without error).",
    ["topic"],
)
SEND_ERRORS = Counter(
    "producer_send_errors_total",
    "Records Kafka failed to deliver after the client's own retries.",
    ["topic"],
)
DLQ = Counter(
    "producer_dlq_total",
    "Frames routed to the dead-letter topic.",
    ["error_type"],
)
DUPLICATES = Counter(
    "producer_duplicates_dropped_total",
    "Trades/quotes dropped as already delivered (connection overlap) or stale.",
    ["kind", "symbol"],
)
RECONNECTS = Counter(
    "producer_reconnects_total",
    "WebSocket sessions that ended and were replaced.",
    ["reason"],
)
TRADE_ID_GAPS = Counter(
    "producer_trade_id_gaps_total",
    "Gaps in the trade id sequence still unfilled after the grace period.",
    ["symbol"],
)
MISSING_TRADES = Counter(
    "producer_missing_trades_total",
    "Number of trade ids inside reported gaps.",
    ["symbol"],
)
GAP_FILLS = Counter(
    "producer_gap_fills_total",
    "Trades that arrived late and filled a known gap.",
    ["symbol"],
)
WS_CONNECTED = Gauge(
    "producer_ws_connected",
    "Open WebSocket sessions that have received at least one frame.",
)
LAST_MESSAGE_AGE = Gauge(
    "producer_last_message_age_seconds",
    "Seconds since the last frame per symbol (updated every second).",
    ["symbol"],
)
EXCHANGE_TO_INGEST = Histogram(
    "producer_exchange_to_ingest_latency_seconds",
    "ingest_ts minus exchange event time (E) for trades.",
    # Fine steps around 0.1 s, the usual value: quantiles are interpolated inside a bucket.
    buckets=(0.01, 0.025, 0.05, 0.075, 0.1, 0.11, 0.125, 0.15, 0.2, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
QUEUE_DEPTH = Gauge(
    "producer_queue_depth",
    "Frames waiting between the WebSocket reader and the Kafka writer.",
)
QUEUE_FULL_WAIT = Counter(
    "producer_queue_full_wait_seconds_total",
    "Time the reader spent blocked on a full queue (back-pressure).",
)
KAFKA_BUFFER_FULL = Counter(
    "producer_kafka_buffer_full_total",
    "Times librdkafka's local queue was full and the writer had to wait.",
)
