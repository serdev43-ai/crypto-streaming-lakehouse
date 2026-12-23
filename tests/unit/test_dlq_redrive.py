from __future__ import annotations

import base64
from typing import Any

import pytest

from csl.batch.dlq_redrive import Resend, plan
from csl.common.config import Settings
from csl.producer.router import dlq_record

SETTINGS = Settings(_env_file=None)  # type: ignore[call-arg]


def ok(topic: str, value: bytes) -> bool:
    return True


def spark_envelope(raw: bytes, topic: str = "md.trades.v1") -> dict[str, Any]:
    """Shaped like silver.dlq_rows."""
    return dlq_record(
        "base64:" + base64.b64encode(raw).decode(),
        "avro_decode",
        f"undecodable Confluent Avro record at {topic}/3@1234 (schema_id=7)",
        topic,
        0,
        stage="spark",
    )


def test_spark_record_goes_back_unchanged_to_its_partition() -> None:
    raw = b"\x00\x00\x00\x00\x07body"
    assert plan(spark_envelope(raw), SETTINGS, ok) == Resend("md.trades.v1", partition=3, raw=raw)


def test_record_that_is_still_broken_is_not_sent_in_circles() -> None:
    out = plan(spark_envelope(b"junk"), SETTINGS, lambda topic, value: False)
    assert out == "still cannot be decoded"


def test_quotes_need_a_flag_because_clickhouse_does_not_deduplicate_them() -> None:
    envelope = spark_envelope(b"\x00\x00\x00\x00\x07body", "md.quotes.v1")
    assert plan(envelope, SETTINGS, ok) == "quote (use --include-quotes)"
    assert isinstance(plan(envelope, SETTINGS, ok, include_quotes=True), Resend)


def test_producer_record_is_parsed_again(ws_lines: list[str]) -> None:
    frame = next(x for x in ws_lines if '"e":"trade"' in x)
    out = plan(dlq_record(frame, "validation", "was a bug", None, 0), SETTINGS, ok)
    assert isinstance(out, Resend)
    assert out.topic == "md.trades.v1" and out.record is not None
    assert out.key == out.record["symbol"]
    assert out.record["source"] == "ws"


@pytest.mark.parametrize("payload", ["not json", "{}"])
def test_producer_record_that_is_still_invalid_is_skipped(payload: str) -> None:
    out = plan(dlq_record(payload, "json", "x", None, 0), SETTINGS, ok)
    assert isinstance(out, str) and out.startswith("still invalid")
