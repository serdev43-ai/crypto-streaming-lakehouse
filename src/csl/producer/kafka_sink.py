"""Kafka producer wrapper with Schema-Registry Avro serialisation.

Delivery guarantees (ADR 0004): `enable.idempotence=true` implies `acks=all`, retries and
≤ 5 in-flight requests, so a retried batch is de-duplicated by the broker and per-partition
order is kept. That covers producer→broker; duplicates across WebSocket reconnects are handled
earlier by `TradeSequencer`, and anything left is removed by the silver MERGE.
"""

from __future__ import annotations

import os
import socket
from typing import Any

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from csl.common.config import Settings
from csl.common.logging import get_logger
from csl.common.schemas import load
from csl.producer import metrics

log = get_logger("csl.producer.kafka")

HTTP_NOT_FOUND = 404


class SchemaNotRegisteredError(RuntimeError):
    """Raised at start-up so a missing/unregistered schema fails fast instead of per message."""


def default_producer_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}"


def producer_config(settings: Settings, client_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap,
        "client.id": client_id,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": settings.kafka_linger_ms,
        "compression.type": settings.kafka_compression,
        # Fail a record (→ delivery error metric) rather than retrying forever during an outage.
        "delivery.timeout.ms": 120_000,
    }


class KafkaSink:
    def __init__(
        self,
        settings: Settings,
        topic_schemas: dict[str, str],
        client_id: str,
        *,
        producer: Producer | None = None,
        registry: SchemaRegistryClient | None = None,
    ) -> None:
        self.registry = registry or SchemaRegistryClient({"url": settings.schema_registry_url})
        auto = settings.schema_auto_register
        # The writer schema is the file this build ships with, not "latest": after ops register a
        # new version, a restarted producer would otherwise write ids Spark does not know yet.
        self._serializers: dict[str, AvroSerializer] = {}
        for topic, schema_name in topic_schemas.items():
            if not auto:
                self._require_registered(f"{topic}-value", schema_name)
            self._serializers[topic] = AvroSerializer(
                self.registry,
                load(schema_name).text,
                conf={"auto.register.schemas": auto, "use.latest.version": False},
            )
        self.failed = 0
        self.producer = producer or Producer(producer_config(settings, client_id))

    def _require_registered(self, subject: str, schema_name: str) -> None:
        try:
            self.registry.lookup_schema(subject, Schema(load(schema_name).text, "AVRO"))
        except SchemaRegistryError as exc:
            if exc.http_status_code != HTTP_NOT_FOUND:
                raise
            raise SchemaNotRegisteredError(
                f"this build's {schema_name!r} schema is not a registered version of {subject!r}; "
                "run `make schemas-check`, then `make schemas-register`"
            ) from exc

    def send(self, topic: str, key: str | None, value: dict[str, Any]) -> None:
        payload = self._serializers[topic](value, SerializationContext(topic, MessageField.VALUE))
        self.producer.produce(
            topic,
            key=key.encode() if key is not None else None,
            value=payload,
            on_delivery=self._delivered,
        )

    def send_raw(self, topic: str, value: bytes, partition: int) -> None:
        """Bytes that are already in the wire format (DLQ redrive)."""
        self.producer.produce(topic, value=value, partition=partition, on_delivery=self._delivered)

    def _delivered(self, err: KafkaError | None, msg: Message) -> None:
        self.failed += err is not None
        self._on_delivery(err, msg)

    @staticmethod
    def _on_delivery(err: KafkaError | None, msg: Message) -> None:
        topic = msg.topic() or "?"
        if err is not None:
            metrics.SEND_ERRORS.labels(topic=topic).inc()
            log.error("kafka_delivery_failed", topic=topic, error=str(err))
        else:
            metrics.MESSAGES_SENT.labels(topic=topic).inc()

    def poll(self, timeout: float) -> int:
        return int(self.producer.poll(timeout))

    def flush(self, timeout: float) -> int:
        return int(self.producer.flush(timeout))
