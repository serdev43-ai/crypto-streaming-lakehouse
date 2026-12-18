from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from csl.common.schemas import load
from csl.producer.messages import TradeEvent, parse_frame
from csl.producer.router import GapLog, Router, Topics, dlq_record, quote_record, trade_record
from csl.producer.sequencing import TradeSequencer
from tests.conftest import ListSink

TOPICS = Topics("t.trades", "t.quotes", "t.dlq")


def make_router(sink: ListSink, tmp_path: Path | None = None, now: float = 1000.0) -> Router:
    gap_log = GapLog(tmp_path / "gaps.jsonl") if tmp_path else None
    return Router(
        sink, TOPICS, "test-1", trades=TradeSequencer(grace_s=0), gap_log=gap_log, clock=lambda: now
    )


def test_fixture_routes_every_frame(ws_lines: list[str]) -> None:
    sink = ListSink()
    router = make_router(sink)
    for line in ws_lines:
        router.handle(line, 1_797_602_260_000)
    n_trades = sum('"e":"trade"' in line for line in ws_lines)
    assert len(sink.on("t.trades")) == n_trades
    assert len(sink.on("t.quotes")) > 0
    assert sink.on("t.dlq") == []
    keys = {key for topic, key, _ in sink.sent}
    assert keys == {"BTCUSDT", "SOLUSDT", "ATOMUSDT"}
    first = sink.on("t.trades")[0]
    assert isinstance(first["price"], Decimal)
    assert first["source"] == "ws" and first["producer_id"] == "test-1"


def test_replayed_frames_are_not_sent_twice(ws_lines: list[str]) -> None:
    sink = ListSink()
    router = make_router(sink)
    for line in ws_lines + ws_lines:  # a reconnect that re-delivers everything
        router.handle(line, 1)
    trades = [(v["symbol"], v["trade_id"]) for v in sink.on("t.trades")]
    assert len(trades) == len(set(trades))
    quotes = [(v["symbol"], v["update_id"]) for v in sink.on("t.quotes")]
    assert len(quotes) == len(set(quotes))


def test_bad_frames_go_to_dlq_and_loop_continues(ws_lines: list[str]) -> None:
    sink = ListSink()
    router = make_router(sink)
    good = ws_lines[0]
    corrupted = [
        "{not json",
        '{"stream":"btcusdt@depth","data":{}}',
        good.replace('"s":"', '"s":"X'),  # symbol no longer matches the stream
        json.dumps({"stream": "btcusdt@trade", "data": {"e": "trade", "p": 1.0}}),
    ]
    for line in [*corrupted, good]:
        router.handle(line, 1)
    dlq = sink.on("t.dlq")
    assert [d["error_type"] for d in dlq] == [
        "json",
        "unsupported_stream",
        "validation",
        "validation",
    ]
    assert all(d["stage"] == "producer" for d in dlq)
    assert dlq[0]["raw_payload"] == "{not json"
    assert dlq[1]["stream"] == "btcusdt@depth"
    assert len(sink.sent) == 5  # 4 DLQ + the good frame


def test_buffer_full_waits_instead_of_dropping(ws_lines: list[str]) -> None:
    sink = ListSink(fail_buffer_times=3)
    make_router(sink).handle(ws_lines[0], 1)
    assert len(sink.sent) == 1
    assert sink.polls >= 3


def test_serialisation_error_dead_letters_the_frame(ws_lines: list[str]) -> None:
    trade_line = next(line for line in ws_lines if '"e":"trade"' in line)
    sink = ListSink(fail_on={"t.trades"})
    make_router(sink).handle(trade_line, 1)
    (dlq,) = sink.on("t.dlq")
    assert dlq["error_type"] == "serialization"
    assert dlq["raw_payload"] == trade_line


def test_gaps_are_logged_to_jsonl(tmp_path: Path, ws_lines: list[str]) -> None:
    trade_line = next(line for line in ws_lines if '"e":"trade"' in line)
    _, event = parse_frame(trade_line)
    assert isinstance(event, TradeEvent)
    later = trade_line.replace(f'"t":{event.trade_id}', f'"t":{event.trade_id + 4}')
    sink = ListSink()
    router = make_router(sink, tmp_path)
    router.handle(trade_line, 1)
    router.handle(later, 1)
    (gap,) = router.check_gaps()
    assert gap.size == 3
    logged = json.loads((tmp_path / "gaps.jsonl").read_text())
    assert logged["first_missing_trade_id"] == event.trade_id + 1
    assert logged["missing"] == 3


def test_binary_dlq_payload_is_base64() -> None:
    record = dlq_record(b"\x00\xff", "json", "boom", None, 1)
    assert record["raw_payload"].startswith("base64:")


def test_records_round_trip_through_avro(ws_lines: list[str]) -> None:
    """Our dicts satisfy the registered Avro schemas, decimals included (mock registry)."""
    registry = SchemaRegistryClient.new_client({"url": "mock://unit"})
    cases = []
    for line in ws_lines[:40]:
        _, event = parse_frame(line)
        if isinstance(event, TradeEvent):
            cases.append(("trade", trade_record(event, 1_797_602_260_000, "p")))
        else:
            cases.append(("quote", quote_record(event, 1_797_602_260_000, "p")))
    cases.append(("dlq_envelope", dlq_record("x", "json", "boom", None, 1_797_602_260_000)))
    for name, record in cases:
        topic = f"rt.{name}"
        ctx = SerializationContext(topic, MessageField.VALUE)
        ser = AvroSerializer(registry, load(name).text, conf={"auto.register.schemas": True})
        de = AvroDeserializer(registry)
        decoded = de(ser(record, ctx), ctx)
        assert decoded is not None
        for field in ("price", "qty", "bid_px", "ask_qty"):
            if field in record:
                assert decoded[field] == record[field]
        assert set(decoded) >= set(record)
