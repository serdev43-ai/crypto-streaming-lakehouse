"""Compare gold.ohlcv_1m with Binance's official 1m klines for one UTC day.

Both sides are exact decimals, so equality is exact: any tolerance would only hide bugs. Every
minute that differs gets one reason:

- missing_window: we have no candle, the exchange has trades (producer or laptop was off);
- missing_trades: our candle has fewer trades than the official one (reconnect gap);
- unexplained: same number of trades (or more) but other values. This would be a bug.

CLI: python -m csl.batch.reconcile --date 2026-12-21   (`make reconcile DATE=...`)
"""

from __future__ import annotations

import argparse
import csv
import io
import sys
import zipfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

from csl.batch import dumps
from csl.batch.dump_csv import to_epoch_ms
from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

MINUTE_MS = 60_000
REASONS = ("missing_window", "missing_trades", "unexplained")


@dataclass(frozen=True)
class Candle:
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trade_count: int


@dataclass
class SymbolResult:
    symbol: str
    minutes_official: int = 0
    minutes_equal: int = 0
    reasons: dict[str, int] = field(default_factory=lambda: dict.fromkeys(REASONS, 0))
    trades_official: int = 0
    trades_gold: int = 0
    volume_official: Decimal = Decimal(0)
    volume_gold: Decimal = Decimal(0)
    examples: list[str] = field(default_factory=list)


def read_klines(zip_path: Path) -> dict[int, Candle]:
    """Minute start (epoch ms) → official candle. Columns: docs/data_sources.md."""
    with zipfile.ZipFile(zip_path) as zf:
        (member,) = zf.namelist()
        text = zf.read(member).decode("utf-8")
    out = {}
    for row in csv.reader(io.StringIO(text)):
        if len(row) != 12:
            raise ValueError(f"{member}: expected 12 columns, got {len(row)}")
        o, h, low, c, v = (Decimal(x) for x in row[1:6])
        out[to_epoch_ms(int(row[0]))] = Candle(o, h, low, c, v, int(row[8]))
    return out


def classify(official: Candle, ours: Candle | None) -> str | None:
    """None = equal. A minute without trades has an official candle (flat) but none in gold."""
    if ours is None:
        return "missing_window" if official.trade_count else None
    if ours == official:
        return None
    return "missing_trades" if ours.trade_count < official.trade_count else "unexplained"


def compare(
    symbol: str, official: Mapping[int, Candle], ours: Mapping[int, Candle]
) -> SymbolResult:
    result = SymbolResult(symbol, minutes_official=len(official))
    for minute, expected in sorted(official.items()):
        actual = ours.get(minute)
        reason = classify(expected, actual)
        result.trades_official += expected.trade_count
        result.volume_official += expected.volume
        if actual is not None:
            result.trades_gold += actual.trade_count
            result.volume_gold += actual.volume
        if reason is None:
            result.minutes_equal += 1
            continue
        result.reasons[reason] += 1
        if reason == "unexplained" and len(result.examples) < 3:
            at = datetime.fromtimestamp(minute / 1000, UTC)
            result.examples.append(f"{symbol} {at:%H:%M}: official {expected}, gold {actual}")
    # A candle the exchange does not have cannot be explained by missing data.
    extra = ours.keys() - official.keys()
    result.reasons["unexplained"] += len(extra)
    return result


def markdown(day: date, run_at: datetime, results: Sequence[SymbolResult]) -> str:
    lines = [
        f"# Reconciliation {day}: gold.ohlcv_1m vs official 1m klines",
        "",
        f"Run {run_at:%Y-%m-%d %H:%M} UTC. Exact comparison of open, high, low, close, volume and "
        "trade count.",
        "",
        "| Symbol | Minutes equal | Missing window | Missing trades | Unexplained "
        "| Trades gold / official | Volume covered |",
        "|---|---|---|---|---|---|---|",
    ]
    for r in results:
        covered = 100 * r.volume_gold / r.volume_official if r.volume_official else Decimal(100)
        lines.append(
            f"| {r.symbol} | {r.minutes_equal} / {r.minutes_official} "
            f"| {r.reasons['missing_window']} | {r.reasons['missing_trades']} "
            f"| {r.reasons['unexplained']} | {r.trades_gold:,} / {r.trades_official:,} "
            f"| {covered:.2f} % |"
        )
    total = sum(r.minutes_official for r in results)
    equal = sum(r.minutes_equal for r in results)
    lines += ["", f"Total: {equal:,} of {total:,} minutes equal."]
    examples = [e for r in results for e in r.examples]
    if examples:
        lines += ["", "Unexplained examples:", *[f"- {e}" for e in examples]]
    return "\n".join(lines)


def gold_candles(spark: SparkSession, table: str, day: date) -> dict[str, dict[int, Candle]]:
    from pyspark.sql import functions as F  # noqa: PLC0415

    start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    out: dict[str, dict[int, Candle]] = {}
    for r in (
        spark.table(table)
        .where(
            (F.col("window_start") >= F.lit(start))
            & (F.col("window_start") < F.lit(start + timedelta(days=1)))
        )
        .select(
            "symbol",
            F.unix_millis("window_start").alias("ms"),
            "open",
            "high",
            "low",
            "close",
            "volume",
            "trade_count",
        )
        .collect()
    ):
        out.setdefault(r["symbol"], {})[int(r["ms"])] = Candle(
            r["open"], r["high"], r["low"], r["close"], r["volume"], int(r["trade_count"])
        )
    return out


def save(
    spark: SparkSession, table: str, day: date, run_at: datetime, results: Sequence[SymbolResult]
) -> None:
    from csl.streaming.gold import local_frame  # noqa: PLC0415

    rows = [
        {
            "run_ts": run_at.replace(tzinfo=None),
            "day": day,
            "symbol": r.symbol,
            "minutes_official": r.minutes_official,
            "minutes_equal": r.minutes_equal,
            **r.reasons,
            "trades_official": r.trades_official,
            "trades_gold": r.trades_gold,
            "volume_official": r.volume_official,
            "volume_gold": r.volume_gold,
        }
        for r in results
    ]
    frame = local_frame(spark, rows, spark.table(table).schema.simpleString())
    frame.coalesce(1).writeTo(table).append()


def reconcile(
    spark: SparkSession, settings: Settings, day: date, cache: Path, run_at: datetime
) -> list[SymbolResult]:
    ours = gold_candles(spark, f"{settings.iceberg_catalog}.gold.ohlcv_1m", day)
    results = []
    for symbol in (s.upper() for s in settings.symbols):
        dump = dumps.DumpFile("klines", symbol, day)
        path = dumps.download(dump, dumps.published_sha256(dump, cache), cache)
        results.append(compare(symbol, read_klines(path), ours.get(symbol, {})))
        path.unlink()
    save(spark, f"{settings.iceberg_catalog}.gold.reconciliation_daily", day, run_at, results)
    return results


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    now = datetime.now(UTC)
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--date", type=date.fromisoformat, default=now.date() - timedelta(days=1), dest="day"
    )
    args = parser.parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-reconcile")
    try:
        results = reconcile(spark, settings, args.day, Path(settings.dump_cache_dir), now)
    except dumps.DumpNotPublishedError as exc:
        print(f"not published yet: {exc}")
        return 2
    finally:
        spark.stop()
    print(markdown(args.day, now, results))
    return 1 if any(r.reasons["unexplained"] for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
