"""The proof behind the drills has to notice a loss, otherwise a green drill means nothing."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from pyspark.sql import SparkSession

from csl.common.config import Settings
from csl.producer.messages import TradeEvent, parse_frame
from csl.producer.router import trade_record
from csl.quality import drill_proof
from csl.streaming.bronze import decode_kafka_frame
from csl.streaming.gold import GoldTables, process_trades
from csl.streaming.silver import SilverSpec, process_batch
from tests.spark.conftest import Framer, kafka_rows

pytestmark = pytest.mark.spark

N = 20
KAFKA_LO = datetime(2026, 12, 18, 11, 59, tzinfo=UTC)  # kafka_rows() stamps 12:00
SPEC = SilverSpec(
    "trades",
    "silver_trades",
    "lake.bronze.trades_raw",
    "lake.silver.trades",
    "lake.silver.trades_rejected",
)


def load_layers(spark: SparkSession, settings: Settings, framer: Framer, lines: list[str]) -> Any:
    """N trades through bronze, silver and gold; returns the minutes they cover."""
    events = [parse_frame(x)[1] for x in lines]
    trades = [e for e in events if isinstance(e, TradeEvent)][:N]
    records = [trade_record(e, e.trade_time_ms + 50, "t") for e in trades]
    kafka = kafka_rows(spark, "md.trades.v1", [framer.frame("trade", r) for r in records])
    columns = spark.table(SPEC.source).columns
    decode_kafka_frame(kafka, framer.schemas("trade"), columns).writeTo(SPEC.source).append()
    process_batch(spark.table(SPEC.source), 1, SPEC, settings)
    process_trades(spark.table(SPEC.target), 1, settings, GoldTables.for_catalog("lake"))
    first = min(e.trade_time_ms for e in trades) // 60_000 * 60
    last = max(e.trade_time_ms for e in trades) // 60_000 * 60 + 60
    return datetime.fromtimestamp(first, UTC), datetime.fromtimestamp(last, UTC)


def test_clean_run_passes(
    tables: SparkSession, settings: Settings, framer: Framer, ws_lines: list[str]
) -> None:
    lo, hi = load_layers(tables, settings, framer, ws_lines)
    trades, _quotes = drill_proof.offset_checks(tables, "lake", KAFKA_LO, KAFKA_LO + timedelta(1))
    assert trades.ok and f"{N} records in 1 partitions, 0 missing, 0 repeated" in trades.detail
    assert all(c.ok for c in drill_proof.trade_checks(tables, "lake", lo, hi))
    silver = drill_proof.silver_counts(tables, "lake", lo, hi, "")
    assert sum(silver.values()) == N
    assert drill_proof.same("g", silver, drill_proof.gold_counts(tables, "lake", lo, hi)).ok


def test_loss_and_duplicates_are_found(
    tables: SparkSession, settings: Settings, framer: Framer, ws_lines: list[str]
) -> None:
    lo, hi = load_layers(tables, settings, framer, ws_lines)
    # Offsets 7-9 vanish, offset 3 is written twice, one trade is lost and one doubled in silver.
    tables.sql("DELETE FROM lake.bronze.trades_raw WHERE kafka_offset BETWEEN 7 AND 9")
    raw = tables.table("lake.bronze.trades_raw").where("kafka_offset = 3")
    raw.writeTo("lake.bronze.trades_raw").append()
    offsets = drill_proof.offset_checks(tables, "lake", KAFKA_LO, KAFKA_LO + timedelta(1))[0]
    assert not offsets.ok and "3 missing, 1 repeated" in offsets.detail

    silver = tables.table("lake.silver.trades")
    ids = [
        (r.symbol, r.trade_id)
        for r in tables.sql(
            "SELECT symbol, trade_id FROM lake.bronze.trades_raw WHERE kafka_offset IN (0, 1) "
            "ORDER BY kafka_offset"
        ).collect()
    ]
    lost, doubled = ids
    tables.sql(
        f"DELETE FROM lake.silver.trades WHERE symbol = '{lost[0]}' AND trade_id = {lost[1]}"
    )
    copy = silver.where(f"symbol = '{doubled[0]}' AND trade_id = {doubled[1]}")
    copy.writeTo("lake.silver.trades").append()
    missing, twice = drill_proof.trade_checks(tables, "lake", lo, hi)
    assert not missing.ok and "1 not in silver" in missing.detail
    assert not twice.ok and "1 duplicate keys" in twice.detail
