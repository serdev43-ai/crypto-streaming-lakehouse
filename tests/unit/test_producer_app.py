from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from prometheus_client import REGISTRY

from csl.common.config import Settings
from csl.common.schemas import load, subjects
from csl.producer.kafka_sink import KafkaSink, SchemaNotRegisteredError, producer_config
from csl.producer.main import Health, Producer, start_http_server
from csl.producer.messages import TradeEvent, parse_frame
from csl.producer.router import trade_record
from tests.conftest import WS_SAMPLE, ListSink

TOPICS = {"md.trades.v1": "trade", "md.quotes.v1": "quote", "md.dlq.v1": "dlq_envelope"}


class FakeKafkaProducer:
    def __init__(self) -> None:
        self.produced: list[tuple[str, bytes | None, bytes]] = []

    def produce(self, topic: str, key: bytes | None, value: bytes, on_delivery: Any) -> None:
        self.produced.append((topic, key, value))

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


class FakeMessage:
    def topic(self) -> str:
        return "md.trades.v1"


def settings(**overrides: Any) -> Settings:
    return Settings(_env_file=None, **overrides)  # type: ignore[call-arg]


def test_subjects_follow_topic_name_strategy() -> None:
    subs = subjects(settings())
    assert subs["md.trades.v1-value"] == "trade"
    assert subs["md.trades.backfill.v1-value"] == "trade"
    assert subs["md.dlq.v1-value"] == "dlq_envelope"
    assert '"name":"TradeV1"' in load("trade").text


def test_producer_config_is_idempotent() -> None:
    conf = producer_config(settings(), "p-1")
    assert conf["enable.idempotence"] is True
    assert conf["acks"] == "all"
    assert conf["compression.type"] == "zstd"


def test_sink_refuses_to_start_without_registered_schemas() -> None:
    registry = SchemaRegistryClient.new_client({"url": "mock://missing"})
    with pytest.raises(SchemaNotRegisteredError, match="make schemas-register"):
        KafkaSink(settings(), TOPICS, "p", producer=FakeKafkaProducer(), registry=registry)  # type: ignore[arg-type]


def variant(name: str, change: Callable[[list[dict[str, Any]]], None]) -> str:
    schema = json.loads(load(name).text)
    change(schema["fields"])
    return json.dumps(schema)


def test_sink_refuses_a_schema_that_was_never_registered() -> None:
    """A developer renamed a field and deployed the producer without registering the schema."""
    registry = SchemaRegistryClient.new_client({"url": "mock://renamed"})
    for topic, name in TOPICS.items():
        text = variant(name, lambda fields: fields[0].update(name="other"))
        registry.register_schema(f"{topic}-value", Schema(text, "AVRO"))
    with pytest.raises(SchemaNotRegisteredError, match="not a registered version"):
        KafkaSink(settings(), TOPICS, "p", producer=FakeKafkaProducer(), registry=registry)  # type: ignore[arg-type]


def test_producer_keeps_its_own_version_after_a_newer_one_is_registered(
    ws_lines: list[str],
) -> None:
    """Order of a schema change: register, restart Spark, deploy the producer. A producer restart
    in between must not switch to an id that Spark cannot decode yet."""
    registry = SchemaRegistryClient.new_client({"url": "mock://evolved"})
    ids = {}
    for topic, name in TOPICS.items():
        ids[topic] = registry.register_schema(f"{topic}-value", Schema(load(name).text, "AVRO"))
    extra = {"name": "exchange", "type": ["null", "string"], "default": None}
    v2 = registry.register_schema(
        "md.trades.v1-value", Schema(variant("trade", lambda f: f.append(extra)), "AVRO")
    )
    fake = FakeKafkaProducer()
    sink = KafkaSink(settings(), TOPICS, "p", producer=fake, registry=registry)  # type: ignore[arg-type]
    _, event = parse_frame(next(x for x in ws_lines if '"e":"trade"' in x))
    assert isinstance(event, TradeEvent)
    sink.send("md.trades.v1", event.symbol, trade_record(event, 1, "p"))
    written = int.from_bytes(fake.produced[0][2][1:5], "big")
    assert written == ids["md.trades.v1"] != v2


def test_sink_serialises_with_registered_schema(ws_lines: list[str]) -> None:
    registry = SchemaRegistryClient.new_client({"url": "mock://registered"})
    for topic, name in TOPICS.items():
        registry.register_schema(f"{topic}-value", Schema(load(name).text, "AVRO"))
    fake = FakeKafkaProducer()
    sink = KafkaSink(settings(), TOPICS, "p", producer=fake, registry=registry)  # type: ignore[arg-type]
    _, event = parse_frame(next(x for x in ws_lines if '"e":"trade"' in x))
    assert isinstance(event, TradeEvent)
    sink.send("md.trades.v1", event.symbol, trade_record(event, 1, "p"))
    topic, key, value = fake.produced[0]
    assert (topic, key) == ("md.trades.v1", event.symbol.encode())
    assert value[0] == 0  # Confluent wire format: magic byte, then a 4-byte schema id
    assert sink.poll(0) == 0 and sink.flush(1) == 0

    sent_before = (
        REGISTRY.get_sample_value("producer_messages_sent_total", {"topic": "md.trades.v1"}) or 0
    )
    KafkaSink._on_delivery(None, FakeMessage())  # type: ignore[arg-type]
    KafkaSink._on_delivery(Exception("boom"), FakeMessage())  # type: ignore[arg-type]
    assert (
        REGISTRY.get_sample_value("producer_messages_sent_total", {"topic": "md.trades.v1"})
        == sent_before + 1
    )
    assert (
        REGISTRY.get_sample_value("producer_send_errors_total", {"topic": "md.trades.v1"}) or 0
    ) >= 1


async def test_replay_mode_end_to_end_with_shutdown(tmp_path: Path, ws_lines: list[str]) -> None:
    s = settings(
        producer_source="replay",
        replay_file=str(WS_SAMPLE),
        replay_speed=0,
        gaps_file=str(tmp_path / "gaps.jsonl"),
        queue_max=16,
    )
    sink = ListSink()
    producer = Producer(s, sink, "test-replay")
    task = asyncio.create_task(producer.run())
    async with asyncio.timeout(10):
        while not (producer.health.replay_done and producer.queue.empty()):
            await asyncio.sleep(0.01)
    ok, info = producer.health.snapshot()
    assert ok and info["mode"] == "replay"
    producer.stop.set()
    await asyncio.wait_for(task, timeout=10)
    n_trades = sum('"e":"trade"' in line for line in ws_lines)
    assert len(sink.on("md.trades.v1")) == n_trades
    assert sink.on("md.dlq.v1") == []
    assert not producer.health.writer_alive


def test_health_endpoint_and_metrics() -> None:
    health = Health("ws", max_age_s=60)
    server = start_http_server(0, health)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        resp = httpx.get(f"{base}/healthz")
        assert resp.status_code == 503  # not connected yet
        assert resp.json()["ws_connected"] is False
        metrics = httpx.get(f"{base}/metrics")
        assert metrics.status_code == 200
        assert "producer_reconnects_total" in metrics.text
        assert httpx.get(f"{base}/nope").status_code == 404
    finally:
        server.shutdown()


def test_failed_deliveries_are_counted() -> None:
    """`make dlq-redrive` commits its offsets only when this stays at zero."""
    registry = SchemaRegistryClient.new_client({"url": "mock://raw"})
    fake = FakeKafkaProducer()
    sink = KafkaSink(settings(), {}, "p", producer=fake, registry=registry)  # type: ignore[arg-type]
    sink._delivered(None, FakeMessage())  # type: ignore[arg-type]
    sink._delivered(Exception("boom"), FakeMessage())  # type: ignore[arg-type]
    assert sink.failed == 1
