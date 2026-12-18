"""Producer → real Redpanda + Schema Registry → consume back with AvroDeserializer.

Needs the compose stack (`make up`); uses throwaway topics/subjects so it never touches the
live `md.*` topics. Run with `make test-int`.
"""

from __future__ import annotations

import asyncio
import json
import socket
import time
import uuid
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from csl.common.config import Settings
from csl.common.schemas import COMPATIBILITY, load
from csl.producer.kafka_sink import KafkaSink
from csl.producer.main import Producer
from tests.conftest import WS_SAMPLE

pytestmark = pytest.mark.integration

BOOTSTRAP = "localhost:19092"
REGISTRY_URL = "http://localhost:8081"


def _reachable(host: str, port: int) -> bool:
    with socket.socket() as sock:
        sock.settimeout(1)
        return sock.connect_ex((host, port)) == 0


@pytest.fixture(scope="module", autouse=True)
def _require_stack() -> None:
    if not (_reachable("localhost", 19092) and _reachable("localhost", 8081)):
        pytest.skip("Redpanda not reachable on localhost:19092/8081 — run `make up` first")


@pytest.fixture
def topics() -> Iterator[dict[str, str]]:
    run = uuid.uuid4().hex[:8]
    names = {
        "trade": f"it.{run}.trades",
        "quote": f"it.{run}.quotes",
        "dlq_envelope": f"it.{run}.dlq",
    }
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    for fut in admin.create_topics(
        [NewTopic(t, num_partitions=6) for t in names.values()]
    ).values():
        fut.result(10)
    registry = SchemaRegistryClient({"url": REGISTRY_URL})
    for schema_name, topic in names.items():
        registry.set_compatibility(subject_name=f"{topic}-value", level=COMPATIBILITY)
        registry.register_schema(f"{topic}-value", Schema(load(schema_name).text, "AVRO"))
    yield names
    for fut in admin.delete_topics(list(names.values())).values():
        fut.result(10)
    for topic in names.values():
        registry.delete_subject(f"{topic}-value", permanent=False)
        registry.delete_subject(f"{topic}-value", permanent=True)


def consume_all(topic: str, expected: int, timeout_s: float = 30) -> list[tuple[Any, ...]]:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"it-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    deserialize = AvroDeserializer(SchemaRegistryClient({"url": REGISTRY_URL}))
    out: list[tuple[Any, ...]] = []
    deadline = time.monotonic() + timeout_s
    try:
        while len(out) < expected:
            msg = consumer.poll(1)
            if msg is None:
                if time.monotonic() > deadline:
                    break
                continue
            assert msg.error() is None, msg.error()
            raw = msg.value() or b""
            value = deserialize(raw, SerializationContext(topic, MessageField.VALUE))
            out.append(
                (
                    (msg.key() or b"").decode(),
                    msg.partition(),
                    int.from_bytes(raw[1:5], "big"),
                    value,
                )
            )
    finally:
        consumer.close()
    return out


async def test_replay_through_redpanda(topics: dict[str, str], tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        kafka_bootstrap=BOOTSTRAP,
        schema_registry_url=REGISTRY_URL,
        topic_trades=topics["trade"],
        topic_quotes=topics["quote"],
        topic_dlq=topics["dlq_envelope"],
        producer_source="replay",
        replay_file=str(WS_SAMPLE),
        replay_speed=0,
        gaps_file=str(tmp_path / "gaps.jsonl"),
    )
    sink = KafkaSink(settings, {v: k for k, v in topics.items()}, client_id="it-producer")
    producer = Producer(settings, sink, "it-producer")
    task = asyncio.create_task(producer.run())
    async with asyncio.timeout(30):
        while not (producer.health.replay_done and producer.queue.empty()):
            await asyncio.sleep(0.05)
    producer.stop.set()
    await task  # flushes librdkafka

    lines = [json.loads(x) for x in WS_SAMPLE.read_text().splitlines()]
    expected_trades = {
        (x["data"]["s"], x["data"]["t"]) for x in lines if x["stream"].endswith("@trade")
    }
    records = await asyncio.to_thread(consume_all, topics["trade"], len(expected_trades))
    assert len(records) == len(expected_trades)
    assert {(v["symbol"], v["trade_id"]) for _, _, _, v in records} == expected_trades

    registry = SchemaRegistryClient({"url": REGISTRY_URL})
    trade_schema_id = registry.get_latest_version(f"{topics['trade']}-value").schema_id
    partitions_by_key: dict[str, set[int]] = defaultdict(set)
    for key, partition, schema_id, value in records:
        assert key == value["symbol"]
        assert schema_id == trade_schema_id
        partitions_by_key[key].add(partition)
    # Keyed by symbol → every symbol lives in exactly one partition (per-symbol ordering).
    assert all(len(p) == 1 for p in partitions_by_key.values())

    quotes = await asyncio.to_thread(consume_all, topics["quote"], 1)
    assert quotes, "quotes topic is empty"
    assert registry.get_compatibility(f"{topics['trade']}-value") == COMPATIBILITY


def test_registry_rejects_breaking_change(topics: dict[str, str]) -> None:
    """Renaming a required field is not BACKWARD compatible (the Phase 7 drill does it for real)."""
    registry = SchemaRegistryClient({"url": REGISTRY_URL})
    broken = json.loads(load("trade").text)
    for field in broken["fields"]:
        if field["name"] == "price":
            field["name"] = "px"
    subject = f"{topics['trade']}-value"
    assert registry.test_compatibility(subject, Schema(json.dumps(broken), "AVRO")) is False
    compatible = json.loads(load("trade").text)
    compatible["fields"].append({"name": "exchange", "type": "string", "default": "binance"})
    assert registry.test_compatibility(subject, Schema(json.dumps(compatible), "AVRO")) is True
