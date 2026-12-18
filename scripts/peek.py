"""Consume a few Avro records from a topic and print them as JSON (debugging aid).

uv run python scripts/peek.py md.trades.v1 -n 5
"""

from __future__ import annotations

import argparse
import json
import uuid

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from csl.common.config import get_settings
from csl.producer.router import decimal_default


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("topic")
    parser.add_argument("-n", type=int, default=5)
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args()
    settings = get_settings()
    deserialize = AvroDeserializer(SchemaRegistryClient({"url": settings.schema_registry_url}))
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": f"peek-{uuid.uuid4()}",  # throwaway group: never moves a real offset
            "auto.offset.reset": "earliest" if args.from_beginning else "latest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([args.topic])
    seen = 0
    try:
        while seen < args.n:
            msg = consumer.poll(10)
            if msg is None:
                print("(no message within 10 s)")
                break
            if msg.error():
                print(f"error: {msg.error()}")
                continue
            value = msg.value() or b""
            schema_id = int.from_bytes(value[1:5], "big") if value[:1] == b"\x00" else None
            record = deserialize(value, SerializationContext(args.topic, MessageField.VALUE))
            meta = {
                "partition": msg.partition(),
                "offset": msg.offset(),
                "schema_id": schema_id,
                "key": (msg.key() or b"").decode(),
            }
            print(json.dumps({**meta, "value": record}, default=decimal_default))
            seen += 1
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
