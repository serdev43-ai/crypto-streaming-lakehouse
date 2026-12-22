"""Recompute gold windows for a time range from silver (late data, replays, backfills).

The streaming gold job already recomputes any window that receives a late row, as long as the
row arrives through silver's stream. This job is for everything that does not: a silver
backfill from data.binance.vision, a fixed DQ rule, a gold table that was dropped. It uses the
same functions as the stream (`csl.streaming.gold`), so batch and streaming results can not
drift apart, and the same MERGE, so running it twice changes nothing but `updated_at`.

The range is processed hour by hour: each hour is at most 15 symbols x 60 minutes of candles,
which is what the driver collects before the MERGE.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger
from csl.streaming import gold

if TYPE_CHECKING:
    from pyspark.sql import Column, SparkSession

log = get_logger(__name__)

CHUNK = timedelta(hours=1)
# One symbol has 1/15 of the rows, so a one-symbol backfill can take bigger steps: a day in
# 4 pairs of commits instead of 24.
ONE_SYMBOL_CHUNK = timedelta(hours=6)
DEFAULT_LOOKBACK = timedelta(hours=2)


def parse_time(value: str) -> datetime:
    """ISO-8601; a value without offset is UTC (gold timestamps are UTC)."""
    ts = datetime.fromisoformat(value)
    return ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)


def chunks(start: datetime, end: datetime, step: timedelta = CHUNK) -> Iterator[tuple[int, int]]:
    """[start, end) in minute-aligned pieces of `step`, as (lo_us, hi_us) inclusive bounds."""
    if end <= start:
        raise ValueError("--to must be after --from")
    lo = gold.floor_us(int(start.timestamp() * gold.US), 60)
    stop = int(end.timestamp() * gold.US)
    width = int(step.total_seconds() * gold.US)
    while lo < stop:
        hi = min(lo + width, stop)
        yield lo, hi - 1
        lo = hi


def _watermark(spark: SparkSession, table: str, column: str, late_s: int) -> int | None:
    from pyspark.sql import functions as F  # noqa: PLC0415

    row = spark.table(table).agg(F.max(F.unix_micros(column)).alias("m")).first()
    if row is None or row["m"] is None:
        return None
    return int(row["m"]) - late_s * gold.US


def reaggregate(
    spark: SparkSession,
    settings: Settings,
    start: datetime,
    end: datetime,
    sink: gold.Sink | None = None,
    now: datetime | None = None,
    symbols: Sequence[str] | None = None,
    quotes: bool = True,
) -> dict[str, int]:
    """Recompute ohlcv_1m, ohlcv_5m and spread_1m for windows starting in [start, end).

    A trade backfill passes its `symbols` and quotes=False: nothing else can have changed."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    tables = gold.GoldTables.for_catalog(settings.iceberg_catalog)
    updated_at = now or datetime.now(UTC)
    late = settings.late_threshold_s
    trade_wm = _watermark(spark, tables.silver_trades, "trade_time", late)
    quote_wm = _watermark(spark, tables.silver_quotes, "ingest_ts", late) if quotes else None
    totals = {"windows_1m": 0, "windows_5m": 0, "spread_1m": 0, "revisions": 0}

    def ts(us: int) -> Column:
        return F.timestamp_micros(F.lit(us))

    step = ONE_SYMBOL_CHUNK if symbols is not None and len(symbols) == 1 else CHUNK
    for lo, hi in chunks(start, end, step):
        if trade_wm is not None:
            touched = spark.table(tables.silver_trades).where(
                F.col("trade_time").between(ts(lo), ts(hi))
            )
            if symbols is not None:
                touched = touched.where(F.col("symbol").isin([s.upper() for s in symbols]))
            keys = touched.select(
                "symbol", gold.window_start("trade_time", 60).alias("window_start")
            ).distinct()
            one, five = gold.recompute_trades(spark, tables, keys, lo, hi, trade_wm, updated_at)
            r1 = gold.merge_windows(spark, one, tables.ohlcv_1m, gold.OHLCV_VALUES, lo, hi)
            lo5, hi5 = gold.floor_us(lo, 300), gold.floor_us(hi, 300)
            r5 = gold.merge_windows(spark, five, tables.ohlcv_5m, gold.OHLCV_VALUES, lo5, hi5)
            totals["windows_1m"] += len(r1.rows)
            totals["windows_5m"] += len(r5.rows)
            totals["revisions"] += r1.revisions + r5.revisions
            if sink is not None:
                sink("ohlcv_1m", r1.rows)
                sink("ohlcv_5m", r5.rows)
        if quote_wm is not None:
            keys = (
                spark.table(tables.silver_quotes)
                .where(F.col("ingest_ts").between(ts(lo), ts(hi)))
                .select("symbol", gold.window_start("ingest_ts", 60).alias("window_start"))
                .distinct()
            )
            sp = gold.recompute_spread(spark, tables, keys, lo, hi, quote_wm, updated_at)
            rs = gold.merge_windows(spark, sp, tables.spread_1m, gold.SPREAD_VALUES, lo, hi)
            totals["spread_1m"] += len(rs.rows)
            totals["revisions"] += rs.revisions
            if sink is not None:
                sink("spread_1m", rs.rows)
        log.info("reaggregate_chunk", lo_us=lo, hi_us=hi, **totals)
    return totals


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.app import make_serving_sink  # noqa: PLC0415
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    now = datetime.now(UTC)
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--from", dest="start", type=parse_time, default=now - DEFAULT_LOOKBACK)
    parser.add_argument("--to", dest="end", type=parse_time, default=now)
    parser.add_argument("--no-serving", action="store_true", help="write Iceberg gold only")
    args = parser.parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-reaggregate-late")
    try:
        sink = None if args.no_serving else make_serving_sink(settings)
        totals = reaggregate(spark, settings, args.start, args.end, sink)
        log.info(
            "reaggregate_done", start=args.start.isoformat(), end=args.end.isoformat(), **totals
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
