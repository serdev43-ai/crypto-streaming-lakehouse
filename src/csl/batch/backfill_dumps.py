"""Fill silver and gold from Binance's daily trade dumps.

    zip → bronze.trades_dump (partition overwrite) → silver.trades (MERGE) → gold → manifest

- The trade id is the same in the dump and on the WebSocket, so silver's MERGE on
  (symbol, trade_id) inserts only what the live stream missed.
- The manifest row is written last. A crash anywhere before it means the file is processed
  again, and every step before it can be repeated.
- Rows go through the same DQ rules and enrichment as live trades (`silver.process_batch`).

Why not through Kafka: ADR 0010.

CLI: python -m csl.batch.backfill_dumps --symbols btcusdt,ethusdt --start D --end D [--force]
     python -m csl.batch.backfill_dumps --gaps D   (only symbols with missing trade ids)
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import islice, pairwise
from pathlib import Path
from typing import TYPE_CHECKING

from csl.batch import dumps, guard
from csl.batch.dump_csv import iter_trades
from csl.batch.reaggregate_late import reaggregate
from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger
from csl.streaming import gold, silver

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = get_logger(__name__)

CSV_SCHEMA = (
    "trade_id BIGINT, price DECIMAL(28,8), qty DECIMAL(28,8), quote_qty DECIMAL(38,16), "
    "time BIGINT, buyer_is_maker BOOLEAN, is_best_match BOOLEAN"
)
ANY_AGE_S = 100 * 365 * 24 * 3600  # the 7-day age rule is for live data
HOURS_PER_MERGE = 2


@dataclass(frozen=True)
class DayIds:
    """Trade-id coverage of one symbol and UTC day in silver, with its neighbours."""

    first: int | None
    last: int | None
    rows: int
    previous_last: int | None = None
    next_first: int | None = None

    def missing(self) -> int | None:
        """Ids missing between the neighbour days' ids. Holes that reach over midnight count in
        full, so this is an upper bound for the day. None if it cannot be bounded: no rows, or no
        neighbour day to say where the day starts or ends."""
        if self.first is None or self.last is None:
            return None
        lo = self.first if self.previous_last is None else self.previous_last + 1
        hi = self.last if self.next_first is None else self.next_first - 1
        found = hi - lo + 1 - self.rows
        if found == 0 and (self.previous_last is None or self.next_first is None):
            return None
        return found


def days(start: date, end: date, today: date) -> list[date]:
    """Inclusive range. Only finished UTC days: today's dump does not exist yet."""
    if end < start:
        raise ValueError("--end is before --start")
    if end >= today:
        raise ValueError(f"--end must be before today ({today}): dumps cover whole past days")
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def day_start(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC)


def gap_log_total(path: Path, day: date) -> dict[str, int]:
    """Missing trades the producer itself reported on this UTC day, per symbol."""
    totals: dict[str, int] = {}
    if not path.exists():
        return totals
    for line in path.read_text(encoding="utf-8").splitlines():
        gap = json.loads(line)
        if datetime.fromtimestamp(gap["detected_at_ms"] / 1000, UTC).date() == day:
            totals[gap["symbol"]] = totals.get(gap["symbol"], 0) + int(gap["missing"])
    return totals


def day_ids(spark: SparkSession, silver_trades: str, day: date) -> dict[str, DayIds]:
    from pyspark.sql import functions as F  # noqa: PLC0415

    start = day_start(day)
    rows = (
        spark.table(silver_trades)
        .where(
            (F.col("trade_time") >= F.lit(start - timedelta(days=1)))
            & (F.col("trade_time") < F.lit(start + timedelta(days=2)))
        )
        .groupBy("symbol", F.to_date("trade_time").alias("d"))
        .agg(
            F.min("trade_id").alias("first"),
            F.max("trade_id").alias("last"),
            F.count(F.lit(1)).alias("n"),
        )
        .collect()
    )
    by_key = {(r["symbol"], r["d"]): r for r in rows}
    out = {}
    for symbol in {r["symbol"] for r in rows}:
        here = by_key.get((symbol, day))
        before = by_key.get((symbol, day - timedelta(days=1)))
        after = by_key.get((symbol, day + timedelta(days=1)))
        out[symbol] = DayIds(
            here["first"] if here else None,
            here["last"] if here else None,
            here["n"] if here else 0,
            before["last"] if before else None,
            after["first"] if after else None,
        )
    return out


def symbols_with_gaps(ids: Mapping[str, DayIds], symbols: Iterable[str]) -> list[str]:
    """Symbols whose day is not provably complete. When in doubt the dump decides: loading a
    complete day only costs the download."""
    empty = DayIds(None, None, 0)
    return [s for s in symbols if ids.get(s, empty).missing() != 0]


def already_loaded(spark: SparkSession, manifest: str, dump: dumps.DumpFile, sha256: str) -> bool:
    from pyspark.sql import functions as F  # noqa: PLC0415

    return bool(
        spark.table(manifest)
        .where(
            (F.col("symbol") == dump.symbol)
            & (F.col("dump_date") == F.lit(dump.day))
            & (F.col("file_sha256") == sha256)
        )
        .count()
    )


def read_csv(spark: SparkSession, csv_path: Path, dump: dumps.DumpFile) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: PLC0415

    raw = spark.read.csv(f"file://{csv_path}", schema=CSV_SCHEMA, mode="FAILFAST")
    # Milliseconds like the live stream: silver's MERGE also matches on the trade_time range.
    # Same unit detection as dump_csv.to_epoch_ms (dumps switched from ms to µs in 2025).
    ms = F.when(F.col("time") >= 10**13, F.expr("time div 1000")).otherwise(F.col("time"))
    return raw.select(
        F.lit(dump.day).alias("dump_date"),
        F.lit(dump.symbol).alias("symbol"),
        "trade_id",
        "price",
        "qty",
        "quote_qty",
        F.timestamp_millis(ms).alias("trade_time"),
        "buyer_is_maker",
        "is_best_match",
        F.lit(dump.name).alias("file_name"),
        F.current_timestamp().alias("loaded_at"),
    )


def check_layout(zip_path: Path, day: date) -> None:
    """Parse the first rows with the strict reader before Spark touches the file: a changed
    column order or time unit must stop the load, not fill silver with nonsense."""
    head = list(islice(iter_trades(zip_path), 1000))
    if not head:
        raise ValueError(f"{zip_path.name} is empty")
    first = datetime.fromtimestamp(head[0].trade_time_ms / 1000, UTC).date()
    if first != day:
        raise ValueError(f"{zip_path.name}: first trade is on {first}, expected {day}")
    if any(b.trade_id <= a.trade_id for a, b in pairwise(head)):
        raise ValueError(f"{zip_path.name}: trade ids are not increasing")


def as_bronze(rows: DataFrame) -> DataFrame:
    """Dump rows in the shape `silver.process_batch` expects. The Kafka coordinates say where
    the row came from: file name, partition -1, trade id as the offset."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    return rows.select(
        F.col("file_name").alias("kafka_topic"),
        F.lit(-1).alias("kafka_partition"),
        F.col("trade_id").alias("kafka_offset"),
        F.lit(None).cast("int").alias("schema_id"),
        F.lit(True).alias("decode_ok"),
        F.lit(None).cast("binary").alias("raw_value"),
        "symbol",
        "trade_id",
        "price",
        "qty",
        "trade_time",
        F.lit(None).cast("timestamp").alias("event_time"),
        "buyer_is_maker",
        F.col("loaded_at").alias("ingest_ts"),
        F.lit("backfill").alias("producer_id"),
        F.lit("dump").alias("source"),
    )


def load_file(
    spark: SparkSession,
    settings: Settings,
    dump: dumps.DumpFile,
    csv_path: Path,
    sha256: str,
    sink: gold.Sink | None = None,
) -> dict[str, int]:
    """One extracted CSV → bronze, silver, gold, manifest."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    cat = settings.iceberg_catalog
    bronze_table, silver_table = f"{cat}.bronze.trades_dump", f"{cat}.silver.trades"
    start = day_start(dump.day)
    end = start + timedelta(days=1)
    guard.check_behind(end, guard.stream_position(spark, silver_table))

    here = (F.col("dump_date") == F.lit(dump.day)) & (F.col("symbol") == dump.symbol)
    read_csv(spark, csv_path, dump).coalesce(1).writeTo(bronze_table).overwrite(here)

    def silver_rows() -> int:
        return (
            spark.table(silver_table)
            .where(
                (F.col("symbol") == dump.symbol)
                & (F.col("trade_time") >= F.lit(start))
                & (F.col("trade_time") < F.lit(end))
            )
            .count()
        )

    before = silver_rows()
    spec = silver.SilverSpec(
        "trades", "backfill_trades", bronze_table, silver_table, f"{silver_table}_rejected"
    )
    old_data = settings.model_copy(update={"dq_max_trade_age_s": ANY_AGE_S})
    totals = {"file_rows": 0, "rejected": 0}
    for hour in range(0, 24, HOURS_PER_MERGE):  # a BTC day is ~2 M trades; keep the heap small
        lo = start + timedelta(hours=hour)
        part = spark.table(bronze_table).where(
            here
            & (F.col("trade_time") >= F.lit(lo))
            & (F.col("trade_time") < F.lit(lo + timedelta(hours=HOURS_PER_MERGE)))
        )
        counts = silver.process_batch(as_bronze(part), hour, spec, old_data)
        totals["file_rows"] += counts["valid"] + counts["rejected"]
        totals["rejected"] += counts["rejected"]
    after = silver_rows()
    totals["silver_new"] = after - before
    reaggregate(spark, settings, start, end, sink, symbols=[dump.symbol], quotes=False)
    spark.sql(
        f"INSERT INTO {cat}.bronze._backfill_manifest VALUES ('{dump.symbol}', "
        f"DATE '{dump.day}', '{sha256}', {totals['file_rows']}, {totals['silver_new']}, "
        "current_timestamp())"
    )
    return totals


def backfill(
    spark: SparkSession,
    settings: Settings,
    files: Iterable[dumps.DumpFile],
    cache: Path,
    sink: gold.Sink | None = None,
    force: bool = False,
) -> Iterator[str]:
    """One report line per file, as soon as it is done, so a crash does not hide what was loaded.
    Sequential on purpose: one download at a time is polite and keeps memory flat."""
    manifest = f"{settings.iceberg_catalog}.bronze._backfill_manifest"
    for dump in files:
        sha256 = dumps.published_sha256(dump, cache)
        if not force and already_loaded(spark, manifest, dump, sha256):
            log.info("backfill_skipped", file=dump.name)
            yield f"{dump.name}: skipped, already in the manifest"
            continue
        zip_path = dumps.download(dump, sha256, cache)
        check_layout(zip_path, dump.day)
        csv_path = dumps.extract(zip_path)
        try:
            totals = load_file(spark, settings, dump, csv_path, sha256, sink)
        finally:
            csv_path.unlink(missing_ok=True)
        zip_path.unlink()  # bronze.trades_dump holds the content now
        log.info("backfill_loaded", file=dump.name, **totals)
        yield (
            f"{dump.name}: {totals['file_rows']:,} trades in the file, "
            f"{totals['silver_new']:,} were missing in silver, {totals['rejected']} rejected"
        )


def _symbols(value: str) -> list[str]:
    return [s.strip().upper() for s in value.split(",") if s.strip()]


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.app import make_serving_sink  # noqa: PLC0415
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    known = [s.upper() for s in settings.symbols]
    today = datetime.now(UTC).date()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--symbols", type=_symbols, default=["BTCUSDT", "ETHUSDT"])
    parser.add_argument("--start", type=date.fromisoformat, default=today - timedelta(days=2))
    parser.add_argument("--end", type=date.fromisoformat, default=today - timedelta(days=1))
    parser.add_argument("--gaps", type=date.fromisoformat, metavar="DAY")
    parser.add_argument("--force", action="store_true", help="ignore the manifest")
    args = parser.parse_args(argv)
    if set(args.symbols) - set(known):
        parser.error(f"not in SYMBOLS: {', '.join(sorted(set(args.symbols) - set(known)))}")
    try:
        wanted = days(args.gaps or args.start, args.gaps or args.end, today)
    except ValueError as exc:
        parser.error(str(exc))
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-backfill")
    code = 0
    try:
        symbols = args.symbols
        if args.gaps:
            table = f"{settings.iceberg_catalog}.silver.trades"
            ids = day_ids(spark, table, args.gaps)
            symbols = symbols_with_gaps(ids, known)
            reported = gap_log_total(Path(settings.gaps_file), args.gaps)
            for s in known:
                missing = ids[s].missing() if s in ids else None
                text = "unknown" if missing is None else f"up to {missing:,}"
                print(f"{s}: missing ids {text}, producer log {reported.get(s, 0):,}")
        files = [dumps.DumpFile("trades", s, d) for d in wanted for s in symbols]
        sink = make_serving_sink(settings)
        for line in backfill(
            spark, settings, files, Path(settings.dump_cache_dir), sink, args.force
        ):
            print(line)
    except (guard.TooCloseToStreamError, dumps.DumpNotPublishedError) as exc:
        print(f"refused: {type(exc).__name__}: {exc}")
        code = 2
    finally:
        spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())
