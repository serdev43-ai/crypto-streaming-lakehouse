"""Spark tests for gold: OHLCV ordering and values, idempotent replays, late revisions,
spread minutes, anomaly flags and the serving sink. Silver rows are written directly."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from csl.batch.reaggregate_late import reaggregate
from csl.common.config import Settings
from csl.streaming.gold import GoldTables, process_quotes, process_trades

pytestmark = pytest.mark.spark

TABLES = GoldTables.for_catalog("lake")
T0 = datetime(2026, 12, 18, 12, 0)  # naive = UTC in the Spark image
NOW = datetime(2026, 12, 18, 13, 0, tzinfo=UTC)


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


def write_trades(
    spark: SparkSession, trades: list[tuple[str, int, str, str, datetime, bool]]
) -> DataFrame:
    """(symbol, trade_id, price, qty, trade_time, buyer_is_maker) → appended to silver.trades;
    returns the appended rows, which is what a gold micro-batch receives."""
    rows = []
    for symbol, trade_id, price, qty, trade_time, maker in trades:
        p, q = Decimal(price), Decimal(qty)
        rows.append(
            (
                symbol,
                trade_id,
                p,
                q,
                p * q,
                "sell" if maker else "buy",
                maker,
                trade_time,
                trade_time,
                trade_time + timedelta(milliseconds=50),
                False,
                "ws",
                "test",
                0,
                trade_id,
                trade_time,
            )
        )
    df = spark.createDataFrame(rows, spark.table(TABLES.silver_trades).schema)
    df.writeTo(TABLES.silver_trades).append()
    return df


def write_quotes(
    spark: SparkSession, quotes: list[tuple[str, int, str, str, str, datetime]]
) -> DataFrame:
    """(symbol, update_id, mid, spread, spread_bps, ingest_ts) → silver.quotes."""
    rows = []
    for symbol, update_id, mid, spread, bps, ts in quotes:
        m, s = Decimal(mid), Decimal(spread)
        rows.append(
            (
                symbol,
                update_id,
                m - s / 2,
                Decimal(1),
                m + s / 2,
                Decimal(1),
                m,
                s,
                Decimal(bps),
                ts,
                "test",
                0,
                update_id,
                ts,
            )
        )
    df = spark.createDataFrame(rows, spark.table(TABLES.silver_quotes).schema)
    df.writeTo(TABLES.silver_quotes).append()
    return df


def candle(spark: SparkSession, table: str, symbol: str, start: datetime) -> Any:
    row = (
        spark.table(table)
        .where(f"symbol = '{symbol}' AND window_start = TIMESTAMP '{start.isoformat(' ')}'")
        .first()
    )
    assert row is not None, (table, symbol, start)
    return row


# Shuffled on purpose; ids 3 and 5 share a millisecond, as do 6 and 7.
MINUTE = [
    ("BTCUSDT", 7, "102", "0.5", at(59.999), True),
    ("BTCUSDT", 4, "99", "1", at(30), False),
    ("BTCUSDT", 5, "101", "2", at(1), True),
    ("BTCUSDT", 8, "103", "1", at(100), True),  # next minute, pushes the watermark
    ("BTCUSDT", 3, "100", "1", at(1), False),
    ("BTCUSDT", 6, "98", "1", at(59.999), False),
]


def test_ohlcv_open_close_follow_trade_time_then_trade_id(
    tables: SparkSession, settings: Settings
) -> None:
    batch = write_trades(tables, MINUTE)
    counts = process_trades(batch, 0, settings, TABLES, now=NOW)

    assert counts["windows_1m"] == 2 and counts["windows_5m"] == 1
    c = candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0)
    assert (c.open, c.high, c.low, c.close) == (
        Decimal("100"),
        Decimal("102"),
        Decimal("98"),
        Decimal("102"),
    )
    assert (c.first_trade_id, c.last_trade_id, c.trade_count) == (3, 7, 5)
    assert c.volume == Decimal("5.5")
    assert c.quote_volume == Decimal("550")  # 100 + 202 + 99 + 51 + 98
    assert c.vwap == Decimal("100")
    assert c.taker_buy_volume == Decimal("3")  # ids 3, 4, 6 had buyer_is_maker = false
    assert c.window_end == at(60)
    # watermark = 12:01:40 - 30 s = 12:01:10: the 12:00 minute is final, 12:01 is not.
    assert c.is_final
    assert not candle(tables, TABLES.ohlcv_1m, "BTCUSDT", at(60)).is_final

    five = candle(tables, TABLES.ohlcv_5m, "BTCUSDT", T0)
    assert (five.open, five.close, five.trade_count) == (Decimal("100"), Decimal("103"), 6)
    assert not five.is_final


def test_replaying_a_batch_changes_nothing(tables: SparkSession, settings: Settings) -> None:
    batch = write_trades(tables, MINUTE)
    first = process_trades(batch, 0, settings, TABLES, now=NOW)
    again = process_trades(batch, 0, settings, TABLES, now=NOW + timedelta(minutes=1))

    assert again == first and again["revisions"] == 0
    assert tables.table(TABLES.ohlcv_1m).count() == 2
    assert tables.table(TABLES.ohlcv_5m).count() == 1


def test_late_trade_recomputes_a_final_window_and_counts_a_revision(
    tables: SparkSession, settings: Settings
) -> None:
    process_trades(write_trades(tables, MINUTE), 0, settings, TABLES, now=NOW)
    late = write_trades(tables, [("BTCUSDT", 2, "97", "1", at(0.5), False)])
    counts = process_trades(late, 1, settings, TABLES, now=NOW + timedelta(minutes=1))

    c = candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0)
    assert (c.open, c.low, c.trade_count, c.first_trade_id) == (Decimal("97"), Decimal("97"), 6, 2)
    # The late batch alone would not make 12:00 final (its watermark is 11:59:30.5); the stored
    # flag is kept, and the change to a final window is counted.
    assert c.is_final
    assert counts["revisions"] == 1  # the 5m window was not final yet, so not a revision
    assert tables.table(TABLES.ohlcv_1m).count() == 2


def test_a_window_is_closed_even_if_no_later_batch_touches_it(
    tables: SparkSession, settings: Settings
) -> None:
    """Live finding: the batch holding a minute's last trade ends before end + 30 s, so its own
    watermark cannot close the window, and nothing recomputes that window afterwards."""
    first = write_trades(
        tables,
        [("BTCUSDT", 1, "100", "1", at(10), False), ("BTCUSDT", 2, "101", "1", at(59), False)],
    )
    process_trades(first, 0, settings, TABLES, now=NOW)
    before = candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0)
    assert not before.is_final

    sent: dict[str, list[dict[str, Any]]] = {}
    other = write_trades(tables, [("ETHUSDT", 1, "3000", "1", at(100), False)])
    later = NOW + timedelta(seconds=30)
    counts = process_trades(other, 1, settings, TABLES, sent.__setitem__, now=later)

    after = candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0)
    assert after.is_final and after.updated_at > before.updated_at
    assert (after.open, after.close, after.trade_count) == (before.open, before.close, 2)
    assert counts["windows_1m"] == 1 and counts["closed"] == 1 and counts["revisions"] == 0
    assert {(r["symbol"], r["is_final"]) for r in sent["ohlcv_1m"]} == {
        ("ETHUSDT", False),
        ("BTCUSDT", True),
    }
    # Nothing left to close: the next batch does not rewrite it.
    more = write_trades(tables, [("ETHUSDT", 2, "3000", "1", at(101), False)])
    assert process_trades(more, 2, settings, TABLES, now=later)["closed"] == 0
    assert tables.table(TABLES.ohlcv_1m).count() == 2


def test_spread_minute_statistics(tables: SparkSession, settings: Settings) -> None:
    batch = write_quotes(
        tables,
        [
            ("ETHUSDT", 11, "3000.00", "0.03", "1.000000", at(5)),
            ("ETHUSDT", 13, "3000.10", "0.09", "3.000000", at(50)),
            ("ETHUSDT", 12, "3000.05", "0.06", "2.000000", at(20)),
            ("ETHUSDT", 14, "3001.00", "0.03", "1.000000", at(95)),
        ],
    )
    counts = process_quotes(batch, 0, settings, TABLES, now=NOW)

    assert (counts["windows_1m"], counts["closed"], counts["revisions"]) == (2, 0, 0)
    newest = datetime.fromtimestamp(counts["watermark_us"] / 1_000_000, UTC).replace(tzinfo=None)
    assert newest == at(95) - timedelta(seconds=settings.late_threshold_s)
    s = candle(tables, TABLES.spread_1m, "ETHUSDT", T0)
    assert (s.avg_spread_bps, s.min_spread_bps, s.max_spread_bps) == (
        Decimal("2.000000"),
        Decimal("1.000000"),
        Decimal("3.000000"),
    )
    assert s.avg_spread == Decimal("0.06") and s.update_count == 3
    assert s.last_mid == Decimal("3000.10")  # update 13 is the last by ingest_ts
    assert s.is_final  # watermark 12:01:05


@pytest.mark.parametrize("dies_at", ["ohlcv_1m", "ohlcv_5m", "anomalies_1m"])
def test_a_retry_after_a_crash_sends_closed_windows_and_anomalies_again(
    tables: SparkSession, settings: Settings, dies_at: str
) -> None:
    """Live finding (2026-12-23): the driver was killed after the MERGE had marked a minute final
    and before ClickHouse got it. The retry saw a final minute and never sent it."""
    first = [("BTCUSDT", 1, "100", "1", at(10), False)]
    process_trades(write_trades(tables, first), 0, settings, TABLES, now=NOW)
    served: dict[str, dict[tuple[str, datetime], bool]] = {}

    def sink(table: str, rows: list[dict[str, Any]]) -> None:
        if table == dies_at and table not in served:
            served[table] = {}
            raise RuntimeError("killed")
        for r in rows:
            served.setdefault(table, {})[r["symbol"], r["window_start"]] = r.get("is_final", True)

    batch = write_trades(
        tables,
        [("BTCUSDT", 2, "101", "1", at(400), False), ("ETHUSDT", 1, "3000", "1", at(401), False)],
    )
    with pytest.raises(RuntimeError, match="killed"):
        process_trades(batch, 1, settings, TABLES, sink, now=NOW)
    process_trades(batch, 1, settings, TABLES, sink, now=NOW + timedelta(seconds=30))

    for name in ("ohlcv_1m", "ohlcv_5m", "anomalies_1m"):
        gold = tables.table(getattr(TABLES, name)).collect()
        stored = {(r.symbol, r.window_start): getattr(r, "is_final", True) for r in gold}
        assert served[name] == stored, name
    assert served["ohlcv_1m"]["BTCUSDT", T0] and served["ohlcv_5m"]["BTCUSDT", T0]


def test_price_and_volume_spike_is_flagged_and_sent_to_the_sink(
    tables: SparkSession, settings: Settings
) -> None:
    trades = [
        ("SOLUSDT", m + 1, "100.1" if m % 2 else "99.9", "1", at(60 * m + 10), False)
        for m in range(41)
    ]
    trades.append(("SOLUSDT", 100, "110", "10", at(60 * 41 + 10), False))  # the spike minute
    trades.append(("SOLUSDT", 101, "110", "1", at(60 * 43 + 30), False))  # watermark 12:43:00
    sent: dict[str, list[dict[str, Any]]] = {}

    def sink(table: str, rows: list[dict[str, Any]]) -> None:
        sent.setdefault(table, []).extend(rows)

    counts = process_trades(write_trades(tables, trades), 0, settings, TABLES, sink, now=NOW)

    flagged = tables.table(TABLES.anomalies_1m).where("is_anomaly").collect()
    assert [(r.window_start, r.is_price_anomaly, r.is_volume_anomaly) for r in flagged] == [
        (at(60 * 41), True, True)
    ]
    assert flagged[0].volume_ratio == pytest.approx(10.0)
    assert not flagged[0].is_spread_anomaly  # no spread minute was written
    assert counts["anomalies"] == 1
    # Evaluated: every final candle up to watermark - 60 s (12:42:00), i.e. minutes 0..41.
    assert tables.table(TABLES.anomalies_1m).count() == 42
    assert len(sent["ohlcv_1m"]) == 43 and len(sent["anomalies_1m"]) == 42
    assert {"symbol", "window_start", "close", "is_final", "updated_at"} <= set(sent["ohlcv_1m"][0])


def test_reaggregate_rebuilds_the_same_gold_as_the_stream(
    tables: SparkSession, settings: Settings
) -> None:
    batch = write_trades(tables, MINUTE)
    process_trades(batch, 0, settings, TABLES, now=NOW)
    process_quotes(
        write_quotes(tables, [("BTCUSDT", 1, "100", "0.02", "2.000000", at(10))]),
        0,
        settings,
        TABLES,
        now=NOW,
    )
    cols = ["symbol", "window_start", "open", "high", "low", "close", "volume", "trade_count"]
    streamed = sorted(tables.table(TABLES.ohlcv_1m).select(*cols).collect())
    for t in (TABLES.ohlcv_1m, TABLES.ohlcv_5m, TABLES.spread_1m):
        tables.sql(f"DELETE FROM {t} WHERE true")

    totals = reaggregate(tables, settings, T0.replace(tzinfo=UTC), at(120).replace(tzinfo=UTC))
    again = reaggregate(tables, settings, T0.replace(tzinfo=UTC), at(120).replace(tzinfo=UTC))

    assert totals == {"windows_1m": 2, "windows_5m": 1, "spread_1m": 1, "revisions": 0}
    assert again == totals  # idempotent: same windows, no value changes
    assert sorted(tables.table(TABLES.ohlcv_1m).select(*cols).collect()) == streamed
    assert tables.table(TABLES.ohlcv_5m).count() == 1
    assert candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0).is_final


def test_gold_sees_silver_rows_committed_by_another_session(
    tables: SparkSession, settings: Settings
) -> None:
    """Live finding: each streaming query runs in its own cloned session with its own Iceberg
    table cache, so gold recomputed windows from stale silver metadata and lost trades."""
    one = [("BTCUSDT", 1, "100", "1", at(1), False)]
    process_trades(write_trades(tables, one), 0, settings, TABLES, now=NOW)  # fills the cache

    silver_session = tables.newSession()
    write_trades(silver_session, [("BTCUSDT", 2, "105", "1", at(20), False)])
    batch = tables.createDataFrame(
        [("BTCUSDT", at(20), "ws")], "symbol string, trade_time timestamp, source string"
    )
    process_trades(batch, 1, settings, TABLES, now=NOW)

    c = candle(tables, TABLES.ohlcv_1m, "BTCUSDT", T0)
    assert (c.trade_count, c.close) == (2, Decimal("105"))
