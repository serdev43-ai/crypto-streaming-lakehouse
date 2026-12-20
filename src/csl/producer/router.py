"""Frames → typed events → Avro records on Kafka, with dedup, gap tracking and a DLQ.

The router is synchronous on purpose: librdkafka's `produce()` only appends to an in-memory
queue and returns immediately, so calling it from the asyncio writer task never blocks the
event loop for long. When that local queue is full (`BufferError`) we wait on `poll()` instead
of dropping — back-pressure travels to the asyncio queue and from there to the WebSocket reader.
"""

from __future__ import annotations

import base64
import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

from pydantic import ValidationError

from csl.common.logging import get_logger
from csl.producer import metrics
from csl.producer.messages import BookTicker, TradeEvent, parse_frame
from csl.producer.sequencing import Decision, Gap, QuoteSequencer, TradeSequencer

log = get_logger("csl.producer.router")

SCHEMA_VERSION = 1
MAX_ERROR_LEN = 2000


class RecordSink(Protocol):
    """What the router needs from Kafka; `KafkaSink` in production, a list in unit tests."""

    def send(self, topic: str, key: str | None, value: dict[str, Any]) -> None: ...
    def poll(self, timeout: float) -> int: ...
    def flush(self, timeout: float) -> int: ...


@dataclass(frozen=True)
class Topics:
    trades: str
    quotes: str
    dlq: str


def trade_record(event: TradeEvent, ingest_ms: int, producer_id: str) -> dict[str, Any]:
    """TradeV1 as a dict; timestamps stay int epoch-ms (fastavro accepts ints)."""
    return {
        "symbol": event.symbol,
        "trade_id": event.trade_id,
        "price": event.price,
        "qty": event.qty,
        "trade_time": event.trade_time_ms,
        "event_time": event.event_time_ms,
        "buyer_is_maker": event.buyer_is_maker,
        "ingest_ts": ingest_ms,
        "producer_id": producer_id,
        "source": "ws",
        "schema_version": SCHEMA_VERSION,
    }


def quote_record(event: BookTicker, ingest_ms: int, producer_id: str) -> dict[str, Any]:
    return {
        "symbol": event.symbol,
        "update_id": event.update_id,
        "bid_px": event.bid_px,
        "bid_qty": event.bid_qty,
        "ask_px": event.ask_px,
        "ask_qty": event.ask_qty,
        "ingest_ts": ingest_ms,
        "producer_id": producer_id,
    }


def dlq_record(
    raw: str | bytes,
    error_type: str,
    message: str,
    stream: str | None,
    ts_ms: int,
    *,
    stage: str = "producer",
) -> dict[str, Any]:
    if isinstance(raw, bytes):
        try:
            payload = raw.decode("utf-8")
        except UnicodeDecodeError:
            payload = "base64:" + base64.b64encode(raw).decode("ascii")
    else:
        payload = raw
    return {
        "raw_payload": payload,
        "error_type": error_type,
        "error_message": message[:MAX_ERROR_LEN],
        "stage": stage,
        "stream": stream,
        "ts": ts_ms,
    }


def classify_error(exc: Exception) -> str:
    if isinstance(exc, json.JSONDecodeError):
        return "json"
    if isinstance(exc, ValidationError):
        return "validation"
    if "unsupported stream" in str(exc):
        return "unsupported_stream"
    return "validation"


def _stream_of(text: str) -> str | None:
    try:
        value = json.loads(text).get("stream")
    except (ValueError, AttributeError):
        return None
    return value if isinstance(value, str) else None


class GapLog:
    """Append-only JSONL of confirmed gaps; the Phase 5 backfill reads it to know what to fill."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def write(self, gap: Gap, producer_id: str) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        line = {
            "symbol": gap.symbol,
            "first_missing_trade_id": gap.first_missing,
            "last_missing_trade_id": gap.last_missing,
            "missing": gap.size,
            "detected_at_ms": int(gap.detected_at * 1000),
            "producer_id": producer_id,
        }
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(line) + "\n")


class Router:
    def __init__(
        self,
        sink: RecordSink,
        topics: Topics,
        producer_id: str,
        *,
        trades: TradeSequencer | None = None,
        quotes: QuoteSequencer | None = None,
        gap_log: GapLog | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.sink = sink
        self.topics = topics
        self.producer_id = producer_id
        self.trades = trades or TradeSequencer()
        self.quotes = quotes or QuoteSequencer()
        self.gap_log = gap_log
        self._clock = clock
        self.last_seen: dict[str, float] = {}

    def handle(self, text: str, recv_ms: int) -> None:
        try:
            frame, event = parse_frame(text)
        except ValueError as exc:
            self.dead_letter(text, classify_error(exc), str(exc), _stream_of(text))
            return
        symbol = event.symbol
        metrics.MESSAGES_RECEIVED.labels(stream=frame.kind, symbol=symbol.lower()).inc()
        self.last_seen[symbol.lower()] = self._clock()
        if isinstance(event, TradeEvent):
            decision = self.trades.observe(symbol, event.trade_id, self._clock())
            if decision is Decision.DUPLICATE:
                metrics.DUPLICATES.labels(kind="trade", symbol=symbol.lower()).inc()
                return
            if decision is Decision.FILL:
                metrics.GAP_FILLS.labels(symbol=symbol.lower()).inc()
            metrics.EXCHANGE_TO_INGEST.observe(max(0, recv_ms - event.event_time_ms) / 1000)
            self._send(
                self.topics.trades, symbol, trade_record(event, recv_ms, self.producer_id), text
            )
        else:
            if not self.quotes.is_new(symbol, event.update_id):
                metrics.DUPLICATES.labels(kind="quote", symbol=symbol.lower()).inc()
                return
            self._send(
                self.topics.quotes, symbol, quote_record(event, recv_ms, self.producer_id), text
            )

    def _send(self, topic: str, key: str | None, value: dict[str, Any], raw: str) -> None:
        while True:
            try:
                self.sink.send(topic, key, value)
                break
            except BufferError:
                metrics.KAFKA_BUFFER_FULL.inc()
                self.sink.poll(0.1)
            except Exception as exc:  # serializer errors: wrong scale, schema not registered...
                if topic == self.topics.dlq:
                    log.error("dlq_send_failed", error=repr(exc))
                    metrics.SEND_ERRORS.labels(topic=topic).inc()
                    return
                self.dead_letter(raw, "serialization", repr(exc), topic)
                return
        self.sink.poll(0)

    def dead_letter(
        self, raw: str | bytes, error_type: str, message: str, stream: str | None
    ) -> None:
        metrics.DLQ.labels(error_type=error_type).inc()
        log.warning("dead_letter", error_type=error_type, error=message[:300], stream=stream)
        record = dlq_record(raw, error_type, message, stream, int(self._clock() * 1000))
        self._send(self.topics.dlq, stream, record, "")

    def check_gaps(self) -> list[Gap]:
        gaps = self.trades.due_gaps(self._clock())
        for gap in gaps:
            metrics.TRADE_ID_GAPS.labels(symbol=gap.symbol.lower()).inc()
            metrics.MISSING_TRADES.labels(symbol=gap.symbol.lower()).inc(gap.size)
            log.warning(
                "gap",
                symbol=gap.symbol,
                first_missing=gap.first_missing,
                last_missing=gap.last_missing,
                missing=gap.size,
            )
            if self.gap_log is not None:
                self.gap_log.write(gap, self.producer_id)
        return gaps


def decimal_default(value: object) -> str:
    """json.dumps helper for debugging output: Decimals and decoded Avro timestamps."""
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(type(value).__name__)
