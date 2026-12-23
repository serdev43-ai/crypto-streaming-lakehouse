"""Send messages from the dead-letter topic back through the pipeline after the cause is fixed.

- stage `spark`: the envelope holds the original Kafka value. It goes back to its topic
  unchanged, so it only helps when the reader changed: for example Spark was restarted and knows
  the schema id now.
- stage `producer`: the envelope holds the WebSocket frame. It is parsed and serialised again
  with the current code.

Safe to repeat: a consumer group remembers what was sent, and a trade that is sent twice is
removed by the silver MERGE and ClickHouse's ReplacingMergeTree. Quotes have no such protection
in ClickHouse, so they are skipped unless --include-quotes is given.

Runs on the host, without Spark. Dry run by default:

CLI: python -m csl.batch.dlq_redrive [--stage spark] [--error-type avro_decode] [--apply]
     (`make dlq-redrive`, `make dlq-redrive APPLY=1`)
"""

from __future__ import annotations

import argparse
import base64
import re
import sys
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from csl.common.config import Settings, get_settings
from csl.producer.messages import TradeEvent, parse_frame
from csl.producer.router import quote_record, trade_record

GROUP = "dlq-redrive"
IDLE_S = 5.0
# Written by silver.dlq_rows: "... at md.trades.v1/3@1234 (schema_id=7)".
POSITION = re.compile(r" at (?P<topic>\S+)/(?P<partition>\d+)@(?P<offset>\d+)")


@dataclass(frozen=True)
class Resend:
    """Either raw bytes for a partition, or a record that still has to be serialised."""

    topic: str
    key: str | None = None
    partition: int | None = None
    raw: bytes | None = None
    record: dict[str, Any] | None = None


def plan(
    envelope: dict[str, Any],
    settings: Settings,
    decodes: Callable[[str, bytes], bool],
    include_quotes: bool = False,
) -> Resend | str:
    """What to send for one envelope, or the reason why nothing can be sent.

    `decodes(topic, value)` is asked first: a message that is still broken would only come back
    to the dead-letter topic, and go round in circles with every redrive."""
    payload = str(envelope["raw_payload"])
    if envelope["stage"] == "spark":
        position = POSITION.search(str(envelope["error_message"]))
        if position is None or not payload.startswith("base64:"):
            return "no position or payload in the envelope"
        topic = position["topic"]
        if topic == settings.topic_quotes and not include_quotes:
            return "quote (use --include-quotes)"
        raw = base64.b64decode(payload.removeprefix("base64:"))
        if not decodes(topic, raw):
            return "still cannot be decoded"
        # The same partition keeps the records of one symbol together, as its key did.
        return Resend(topic, partition=int(position["partition"]), raw=raw)
    try:
        _, event = parse_frame(payload)
    except ValueError as exc:
        return f"still invalid: {type(exc).__name__}"
    now_ms = int(time.time() * 1000)
    if isinstance(event, TradeEvent):
        record = trade_record(event, now_ms, GROUP)
        return Resend(settings.topic_trades, key=event.symbol, record=record)
    if not include_quotes:
        return "quote (use --include-quotes)"
    return Resend(
        settings.topic_quotes, key=event.symbol, record=quote_record(event, now_ms, GROUP)
    )


def run(settings: Settings, args: argparse.Namespace) -> int:
    from confluent_kafka import Consumer  # noqa: PLC0415
    from confluent_kafka.schema_registry import SchemaRegistryClient  # noqa: PLC0415
    from confluent_kafka.schema_registry.avro import AvroDeserializer  # noqa: PLC0415
    from confluent_kafka.schema_registry.error import SchemaRegistryError  # noqa: PLC0415
    from confluent_kafka.serialization import (  # noqa: PLC0415
        MessageField,
        SerializationContext,
        SerializationError,
    )

    from csl.producer.kafka_sink import HTTP_NOT_FOUND, KafkaSink  # noqa: PLC0415

    sink = KafkaSink(
        settings, {settings.topic_trades: "trade", settings.topic_quotes: "quote"}, GROUP
    )
    decode = AvroDeserializer(SchemaRegistryClient({"url": settings.schema_registry_url}))

    def decodes(topic: str, value: bytes) -> bool:
        try:
            return decode(value, SerializationContext(topic, MessageField.VALUE)) is not None
        except (SerializationError, SchemaRegistryError, ValueError, EOFError, LookupError) as exc:
            if isinstance(exc, SchemaRegistryError) and exc.http_status_code != HTTP_NOT_FOUND:
                raise  # the registry is down: that says nothing about the message
            return False

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            # One group per filter: a filtered run must not mark the skipped messages as done.
            "group.id": "-".join([GROUP, args.stage or "all", args.error_type or "all"]),
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.topic_dlq])
    outcome: Counter[str] = Counter()
    last = time.monotonic()
    # The first message needs a group join, which takes a few seconds.
    patience = IDLE_S * 3
    try:
        while time.monotonic() - last < patience:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error() is not None:
                raise RuntimeError(str(message.error()))
            last, patience = time.monotonic(), IDLE_S
            context = SerializationContext(settings.topic_dlq, MessageField.VALUE)
            envelope: Any = decode(message.value(), context)
            if args.stage and envelope["stage"] != args.stage:
                outcome["filtered out"] += 1
                continue
            if args.error_type and envelope["error_type"] != args.error_type:
                outcome["filtered out"] += 1
                continue
            step = plan(envelope, settings, decodes, args.include_quotes)
            if isinstance(step, str):
                outcome[f"skipped: {step}"] += 1
                continue
            print(
                f"{'send' if args.apply else 'would send'}  dlq@{message.offset()} -> {step.topic}"
                f"  {envelope['error_type']}: {envelope['error_message'][:110]}"
            )
            outcome["sent" if args.apply else "would send"] += 1
            if not args.apply:
                continue
            if step.raw is not None:
                sink.send_raw(step.topic, step.raw, step.partition or 0)
            else:
                sink.send(step.topic, step.key, step.record or {})
        if args.apply:
            # Offsets only after the broker has everything: a crash repeats, it never loses.
            unsent = sink.flush(30)
            if unsent or sink.failed:
                raise RuntimeError(
                    f"{unsent + sink.failed} messages were not delivered; offsets not committed"
                )
            if outcome:
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()
    for name, count in sorted(outcome.items()):
        print(f"{count:>7,}  {name}")
    if not outcome:
        print("nothing new in the dead-letter topic")
    elif not args.apply:
        print("dry run; add --apply (make dlq-redrive APPLY=1) to send")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--stage", choices=["producer", "spark"])
    parser.add_argument("--error-type")
    parser.add_argument("--include-quotes", action="store_true")
    parser.add_argument("--apply", action="store_true", help="really send")
    return run(get_settings(), parser.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
