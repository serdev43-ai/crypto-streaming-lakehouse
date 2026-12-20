"""Spark tests: Confluent Avro decoding, DQ rules, MERGE idempotency, enrichment, DLQ."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from csl.common.config import Settings
from csl.producer.messages import BookTicker, TradeEvent, parse_frame
from csl.producer.router import quote_record, trade_record
from csl.streaming.bronze import decode_kafka_frame
from csl.streaming.silver import SilverSpec, process_batch
from tests.spark.conftest import Framer, kafka_rows

pytestmark = pytest.mark.spark

INGEST_MS = 1_797_602_260_000  # 2026-12-18T...; only differences matter

TRADES = SilverSpec(
    "trades",
    "silver_trades",
    "lake.bronze.trades_raw",
    "lake.silver.trades",
    "lake.silver.trades_rejected",
)
QUOTES = SilverSpec(
    "quotes",
    "silver_quotes",
    "lake.bronze.quotes_raw",
    "lake.silver.quotes",
    "lake.silver.quotes_rejected",
)


def _utc(ms: int) -> datetime:
    """PySpark returns naive datetimes in the process time zone (UTC in the image)."""
    return datetime.fromtimestamp(ms / 1000, UTC).replace(tzinfo=None)


def fixture_trades(ws_lines: list[str], n: int = 30) -> list[dict[str, Any]]:
    out = []
    for line in ws_lines:
        _, event = parse_frame(line)
        if isinstance(event, TradeEvent):
            # Received 50 ms after the trade: not late.
            out.append(trade_record(event, event.trade_time_ms + 50, "producer-test"))
        if len(out) == n:
            break
    return out


def fixture_quotes(ws_lines: list[str], n: int = 30) -> list[dict[str, Any]]:
    out = []
    for line in ws_lines:
        _, event = parse_frame(line)
        if isinstance(event, BookTicker):
            out.append(quote_record(event, INGEST_MS, "producer-test"))
        if len(out) == n:
            break
    return out


def bronze_frame(
    spark: SparkSession,
    framer: Framer,
    name: str,
    table: str,
    values: list[bytes | None],
    first_offset: int = 0,
) -> DataFrame:
    columns = spark.table(table).columns
    raw = kafka_rows(spark, f"md.{name}s.v1", values, first_offset)
    return decode_kafka_frame(raw, framer.schemas(name), columns)


def test_decode_matches_source_records(
    tables: SparkSession, framer: Framer, ws_lines: list[str]
) -> None:
    records = fixture_trades(ws_lines)
    values: list[bytes | None] = [framer.frame("trade", r) for r in records]
    rows = bronze_frame(tables, framer, "trade", "lake.bronze.trades_raw", values).collect()

    assert len(rows) == len(records)
    for row, rec in zip(rows, records, strict=True):
        assert row.decode_ok and row.raw_value is None
        assert row.schema_id == framer.ids["trade"]
        assert (row.symbol, row.trade_id) == (rec["symbol"], rec["trade_id"])
        assert row.price == rec["price"] and isinstance(row.price, Decimal)
        assert row.qty == rec["qty"]
        assert row.trade_time == _utc(rec["trade_time"])
        assert row.buyer_is_maker == rec["buyer_is_maker"]


def test_undecodable_frames_are_kept_not_dropped(
    tables: SparkSession, framer: Framer, ws_lines: list[str]
) -> None:
    good = framer.frame("trade", fixture_trades(ws_lines, 1)[0])
    values: list[bytes | None] = [
        b"\x01" + good[1:],  # wrong magic byte
        b"\x00" + (999).to_bytes(4, "big") + good[5:],  # schema id unknown to the job
        good[:9],  # truncated body
        b"\x00\x00",  # shorter than the header
        None,  # tombstone
        good,
    ]
    df = bronze_frame(tables, framer, "trade", "lake.bronze.trades_raw", values)
    rows = df.orderBy("kafka_offset").collect()

    assert [r.decode_ok for r in rows] == [False, False, False, False, False, True]
    assert rows[1].schema_id == 999
    assert bytes(rows[0].raw_value) == values[0]
    assert rows[5].raw_value is None
    # Bronze accepts all of them: nothing is lost before silver.
    df.writeTo("lake.bronze.trades_raw").append()
    assert tables.table("lake.bronze.trades_raw").count() == 6


def test_trade_merge_is_idempotent_and_dedups_within_batch(
    tables: SparkSession, framer: Framer, settings: Settings, ws_lines: list[str]
) -> None:
    records = fixture_trades(ws_lines, 20)
    values: list[bytes | None] = [framer.frame("trade", r) for r in records]
    # The same 20 trades twice in one batch (e.g. a producer resend) → 40 bronze rows.
    batch = bronze_frame(tables, framer, "trade", "lake.bronze.trades_raw", values + values)

    first = process_batch(batch, 0, TRADES, settings)
    replay = process_batch(batch, 0, TRADES, settings)  # crash before checkpoint commit

    silver = tables.table("lake.silver.trades")
    assert first == {"valid": 20, "rejected": 0, "dlq": 0}
    assert replay["valid"] == 20  # the MERGE saw them, but inserted nothing new
    assert silver.count() == 20
    assert silver.groupBy("symbol", "trade_id").count().where("count > 1").count() == 0


def test_trade_enrichment(
    tables: SparkSession, framer: Framer, settings: Settings, ws_lines: list[str]
) -> None:
    on_time, late = fixture_trades(ws_lines, 2)
    late["ingest_ts"] = late["trade_time"] + (settings.late_threshold_s + 1) * 1000
    values: list[bytes | None] = [framer.frame("trade", on_time), framer.frame("trade", late)]
    batch = bronze_frame(tables, framer, "trade", "lake.bronze.trades_raw", values)
    process_batch(batch, 0, TRADES, settings)

    rows = {r.trade_id: r for r in tables.table("lake.silver.trades").collect()}
    a, b = rows[on_time["trade_id"]], rows[late["trade_id"]]
    assert (a.is_late, b.is_late) == (False, True)
    assert a.quote_qty == on_time["price"] * on_time["qty"]  # exact Decimal product
    assert a.side == ("sell" if on_time["buyer_is_maker"] else "buy")


def test_trade_dq_rejects_once(
    tables: SparkSession, framer: Framer, settings: Settings, ws_lines: list[str]
) -> None:
    base = fixture_trades(ws_lines, 1)[0]
    cases = {
        "price_out_of_range": {**base, "trade_id": 1, "price": Decimal("0")},
        "qty_out_of_range": {**base, "trade_id": 2, "qty": Decimal("10000000000")},
        "unknown_symbol": {**base, "trade_id": 3, "symbol": "FOOUSDT"},
        "trade_in_future": {**base, "trade_id": 4, "trade_time": 4_102_444_800_000},
    }
    values: list[bytes | None] = [framer.frame("trade", r) for r in cases.values()]
    batch = bronze_frame(tables, framer, "trade", "lake.bronze.trades_raw", values)

    assert process_batch(batch, 0, TRADES, settings)["rejected"] == 4
    process_batch(batch, 0, TRADES, settings)

    rejected = tables.table("lake.silver.trades_rejected").collect()
    assert {r.trade_id: r.reject_reason for r in rejected} == {
        1: "price_out_of_range",
        2: "qty_out_of_range",
        3: "unknown_symbol",
        4: "trade_in_future",
    }
    assert tables.table("lake.silver.trades").count() == 0


def test_undecodable_rows_go_to_dlq(
    tables: SparkSession, framer: Framer, settings: Settings, ws_lines: list[str]
) -> None:
    good = framer.frame("trade", fixture_trades(ws_lines, 1)[0])
    batch = bronze_frame(
        tables, framer, "trade", "lake.bronze.trades_raw", [b"\x01garbage", good], 100
    )
    sent: list[dict[str, Any]] = []

    def dlq(rows: list[dict[str, Any]]) -> int:
        sent.extend(rows)
        return len(rows)

    counts = process_batch(batch, 0, TRADES, settings, dlq)

    assert counts == {"valid": 1, "rejected": 0, "dlq": 1}
    (envelope,) = sent
    assert envelope["stage"] == "spark" and envelope["error_type"] == "avro_decode"
    assert envelope["stream"] == "md.trades.v1"
    assert "md.trades.v1/0@100" in envelope["error_message"]
    assert envelope["raw_payload"].startswith("base64:")


def test_quotes_derived_columns_and_crossed_book(
    tables: SparkSession, framer: Framer, settings: Settings, ws_lines: list[str]
) -> None:
    quotes = fixture_quotes(ws_lines, 10)
    crossed = {**quotes[0], "update_id": 1, "bid_px": quotes[0]["ask_px"] + Decimal("1")}
    values: list[bytes | None] = [framer.frame("quote", q) for q in [*quotes, crossed]]
    batch = bronze_frame(tables, framer, "quote", "lake.bronze.quotes_raw", values)

    counts = process_batch(batch, 0, QUOTES, settings)
    process_batch(batch, 0, QUOTES, settings)

    unique = {(q["symbol"], q["update_id"]) for q in quotes}
    assert counts["rejected"] == 1
    assert tables.table("lake.silver.quotes").count() == len(unique)
    (rej,) = tables.table("lake.silver.quotes_rejected").collect()
    assert rej.reject_reason == "crossed_book"

    q = quotes[0]
    row = (
        tables.table("lake.silver.quotes")
        .where(f"symbol = '{q['symbol']}' AND update_id = {q['update_id']}")
        .first()
    )
    assert row is not None
    assert row.mid == (q["bid_px"] + q["ask_px"]) / 2
    assert row.spread == q["ask_px"] - q["bid_px"]
    assert row.spread_bps == (row.spread * 10_000 / row.mid).quantize(
        Decimal("0.000001"), rounding=ROUND_HALF_UP
    )
