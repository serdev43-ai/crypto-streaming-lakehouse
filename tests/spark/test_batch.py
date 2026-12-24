"""Batch side against real data: replay, dump backfill (a full real day), DQ checks."""

from __future__ import annotations

import shutil
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from csl.batch import backfill_dumps, demos, dumps, guard
from csl.batch.reconcile import compare, gold_candles, read_klines, reconcile
from csl.batch.replay_offsets import replay, state
from csl.common.config import Settings
from csl.quality import dq
from csl.streaming.gold import GoldTables, process_trades
from tests.spark.conftest import Framer, kafka_rows
from tests.spark.test_bronze_silver import fixture_trades
from tests.spark.test_gold import at, write_trades

pytestmark = pytest.mark.spark

DUMPS = Path(__file__).resolve().parents[1] / "fixtures" / "dumps"
DAY = date(2026, 12, 16)
DUMP = dumps.DumpFile("trades", "ATOMUSDT", DAY)
TABLES = GoldTables.for_catalog("lake")


@pytest.fixture
def local_dumps(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """data.binance.vision replaced by the recorded files; returns the URLs asked for."""
    asked: list[str] = []

    def get(url: str, target: Path) -> None:
        asked.append(url)
        shutil.copy(DUMPS / url.rsplit("/", 1)[1], target)

    monkeypatch.setattr(dumps.published_sha256, "__defaults__", (get,))
    monkeypatch.setattr(dumps.download, "__defaults__", (get,))
    return asked


def test_backfill_of_a_real_day_overlapping_live_trades_matches_the_official_candles(
    tables: SparkSession, settings: Settings, local_dumps: list[str], tmp_path: Path
) -> None:
    spark = tables
    zip_path = tmp_path / DUMP.name
    shutil.copy(DUMPS / DUMP.name, zip_path)
    rows = list(backfill_dumps.iter_trades(zip_path))
    # The live stream saw every third trade of the day.
    live = [
        (
            "ATOMUSDT",
            t.trade_id,
            str(t.price),
            str(t.qty),
            datetime.fromtimestamp(t.trade_time_ms / 1000, UTC).replace(tzinfo=None),
            t.buyer_is_maker,
        )
        for t in rows[::3]
    ]
    write_trades(spark, live)
    # ... and is far past that day, so the guard lets the backfill in.
    write_trades(spark, [("BTCUSDT", 1, "1", "1", at(0), True)])

    lines = list(backfill_dumps.backfill(spark, settings, [DUMP], tmp_path / "cache"))

    assert len(rows) == 17_978
    assert lines == [
        f"{DUMP.name}: 17,978 trades in the file, {17_978 - len(live):,} were missing in silver, "
        "0 rejected"
    ]
    atom = spark.table(TABLES.silver_trades).where("symbol = 'ATOMUSDT'")
    assert atom.count() == atom.select("trade_id").distinct().count() == 17_978
    assert atom.where("source = 'ws'").count() == len(live), "live rows are not overwritten"

    klines = dumps.DumpFile("klines", "ATOMUSDT", DAY)
    ours = gold_candles(spark, TABLES.ohlcv_1m, DAY)["ATOMUSDT"]
    result = compare("ATOMUSDT", read_klines(DUMPS / klines.name), ours)
    assert result.minutes_equal == 1440, result

    one = settings.model_copy(update={"symbols": ("atomusdt",)})
    reconcile(spark, one, DAY, tmp_path / "cache", datetime(2026, 12, 17, 5, tzinfo=UTC))
    saved = spark.table("lake.gold.reconciliation_daily").collect()
    assert [(r.symbol, r.minutes_equal, r.trades_gold) for r in saved] == [
        ("ATOMUSDT", 1440, 17_978)
    ]

    # Second run: only the ~100-byte checksum file is fetched.
    local_dumps.clear()
    again = list(backfill_dumps.backfill(spark, settings, [DUMP], tmp_path / "cache"))
    assert again == [f"{DUMP.name}: skipped, already in the manifest"]
    assert local_dumps == [f"{DUMP.url}.CHECKSUM"]


def test_a_backfill_interrupted_before_the_manifest_is_repeated_without_duplicates(
    tables: SparkSession,
    settings: Settings,
    local_dumps: list[str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spark = tables

    def crash(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("killed")

    with monkeypatch.context() as m:
        m.setattr(backfill_dumps, "reaggregate", crash)
        with pytest.raises(RuntimeError, match="killed"):
            list(backfill_dumps.backfill(spark, settings, [DUMP], tmp_path))
    assert spark.table("lake.bronze._backfill_manifest").count() == 0

    monkeypatch.setattr(backfill_dumps, "reaggregate", lambda *_a, **_k: {})
    (line,) = backfill_dumps.backfill(spark, settings, [DUMP], tmp_path)
    assert "0 were missing in silver" in line
    assert spark.table("lake.bronze.trades_dump").count() == 17_978
    assert spark.table(TABLES.silver_trades).count() == 17_978
    assert spark.table("lake.bronze._backfill_manifest").count() == 1


def test_the_gold_stream_leaves_dump_rows_to_the_backfill(
    tables: SparkSession, settings: Settings
) -> None:
    batch = write_trades(tables, [("BTCUSDT", 1, "100", "1", at(1), False)])
    counts = process_trades(batch.withColumn("source", F.lit("dump")), 1, settings, TABLES)
    assert counts["windows_1m"] == 0
    assert tables.table(TABLES.ohlcv_1m).count() == 0


def test_replay_twice_changes_nothing_and_fills_what_was_lost(
    tables: SparkSession, settings: Settings, framer: Framer, ws_lines: list[str]
) -> None:
    spark = tables
    records = fixture_trades(ws_lines, 60)
    values: list[bytes | None] = [framer.frame("trade", r) for r in records]
    start = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    end = start + timedelta(minutes=10)

    def read(_start: datetime, _end: datetime) -> DataFrame:
        return kafka_rows(spark, "md.trades.v1", values)

    # The stream is a day ahead of the replayed range.
    write_trades(spark, [("BTCUSDT", 1, "1", "1", at(86_400), True)])
    whole_day = (start - timedelta(days=1), start + timedelta(hours=20))
    empty = state(spark, settings, *whole_day)
    first = replay(spark, settings, read, framer.schemas("trade"), start, end)
    filled = state(spark, settings, *whole_day)
    second = replay(spark, settings, read, framer.schemas("trade"), start, end)

    assert first["read"] == second["read"] == 60
    assert empty["silver.trades"].rows == 0
    assert filled["silver.trades"].rows == 60
    assert filled["gold.ohlcv_1m"].rows > 0
    assert state(spark, settings, *whole_day) == filled


def test_replay_refuses_a_range_the_stream_has_not_passed(
    tables: SparkSession, settings: Settings, framer: Framer
) -> None:
    write_trades(tables, [("BTCUSDT", 1, "1", "1", at(0), True)])
    end = datetime(2026, 12, 18, 11, 58, tzinfo=UTC)
    with pytest.raises(guard.TooCloseToStreamError):
        replay(
            tables,
            settings,
            lambda *_: pytest.fail("must not read Kafka"),
            framer.schemas("trade"),
            end - timedelta(minutes=10),
            end,
        )


def test_dq_passes_on_clean_data_and_fails_on_a_planted_duplicate(
    tables: SparkSession, settings: Settings
) -> None:
    spark = tables
    now = datetime(2026, 12, 18, 13, 6, tzinfo=UTC)  # last settled hour: 12:00-13:00
    symbols = settings.model_copy(update={"symbols": ("btcusdt",)})
    trades = [("BTCUSDT", i, "100", "1", at(i * 60), False) for i in range(65)]
    batch = write_trades(spark, trades)
    process_trades(batch, 1, settings, TABLES)
    names = {
        "duplicates_silver_trades",
        "trade_id_gap_ratio",
        "invalid_trades",
        "volume_gold_vs_silver",
        "freshness_market_s",
        "freshness_slowest_symbol_s",
    }
    checks = [c for c in dq.build_checks(symbols, now) if c.name in names]

    clean = {r.check.name: r for r in dq.run_checks(spark, checks)}
    assert all(r.ok for r in clean.values()), dq.table(list(clean.values()))

    write_trades(spark, [("BTCUSDT", 5, "100", "1", at(300), False)])  # a plain append, no MERGE
    broken = {r.check.name: r for r in dq.run_checks(spark, checks)}
    assert broken["duplicates_silver_trades"].observed == 1
    assert not broken["duplicates_silver_trades"].ok
    assert not broken["volume_gold_vs_silver"].ok, "gold no longer matches silver"
    assert broken["freshness_market_s"].ok

    dq.save(spark, "lake.gold.dq_results", now, list(broken.values()))
    saved = {r.check_name: r.status for r in spark.table("lake.gold.dq_results").collect()}
    assert saved["duplicates_silver_trades"] == "fail"
    assert saved["invalid_trades"] == "pass"


def test_dq_sees_an_outage_at_the_start_of_the_hour(
    tables: SparkSession, settings: Settings
) -> None:
    """Ids 1-9 at 11:59, then nothing until 12:30. Inside the hour the ids have no hole."""
    now = datetime(2026, 12, 18, 13, 6, tzinfo=UTC)
    before = [("BTCUSDT", i, "100", "1", at(-60), False) for i in range(1, 10)]
    after = [("BTCUSDT", i, "100", "1", at(1800), False) for i in range(20, 30)]
    write_trades(tables, before + after)
    checks = [c for c in dq.build_checks(settings, now) if c.name == "trade_id_gap_ratio"]
    (result,) = dq.run_checks(tables, checks)
    assert not result.ok
    assert result.detail == "10 of 20 ids missing"


@pytest.mark.parametrize(("offset_s", "ok"), [(3900, True), (-60, False)])
def test_dq_hour_without_trades_fails_unless_the_stack_is_younger(
    tables: SparkSession, settings: Settings, offset_s: int, ok: bool
) -> None:
    """First trade at 13:05 (a fresh clone, was a false alert) or a silent hour after 11:59."""
    now = datetime(2026, 12, 18, 13, 6, tzinfo=UTC)
    write_trades(tables, [("BTCUSDT", 1, "100", "1", at(offset_s), False)])
    checks = [c for c in dq.build_checks(settings, now) if c.name == "trade_id_gap_ratio"]
    (result,) = dq.run_checks(tables, checks)
    assert result.ok is ok


def test_every_dq_statement_runs_on_empty_tables(tables: SparkSession, settings: Settings) -> None:
    results = dq.run_checks(tables, dq.build_checks(settings, datetime.now(UTC)))
    assert [r.check.name for r in results if r.error] == []


@pytest.mark.parametrize("name", ["time-travel", "partition-evolution"])
def test_demos_run_and_clean_up(
    tables: SparkSession, name: str, capsys: pytest.CaptureFixture[str]
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None, hour=0, minute=1)
    write_trades(tables, [(s, i, "10", "1", now, False) for i, s in enumerate("ABCDEF")])
    demos.DEMOS[name](tables, "lake")
    out = capsys.readouterr().out
    assert ("Repaired" if name == "time-travel" else "Old files keep spec 0") in out
    assert tables.sql("SHOW TABLES IN demo").count() == 0
