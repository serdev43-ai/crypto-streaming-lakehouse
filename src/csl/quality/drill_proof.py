"""Did a failure lose or duplicate anything? Five checks over a time range, for the drills.

    Kafka -> bronze      every offset between the first and the last one is there exactly once
    bronze -> silver     every decoded trade is in silver
    silver               no (symbol, trade_id) twice
    silver -> gold       trade_count of every 1m window equals a recount
    silver -> ClickHouse the same trades per symbol and minute (ClickHouse reads Kafka itself)

The range must be over: both ends on a whole minute, and gold final up to the end.

CLI: python -m csl.quality.drill_proof --from 2026-12-23T08:00 --to 2026-12-23T08:12
     (`make drill-proof FROM=... TO=...`)
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from typing import TYPE_CHECKING, Any

from csl.batch.reaggregate_late import parse_time
from csl.common.config import Settings, get_settings
from csl.quality.checks import Check, report

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

Counts = dict[tuple[str, int], int]


def between(column: str, lo: datetime, hi: datetime) -> str:
    fmt = "%Y-%m-%d %H:%M:%S"
    return f"{column} >= TIMESTAMP '{lo:{fmt}}' AND {column} < TIMESTAMP '{hi:{fmt}}'"


def offset_checks(spark: SparkSession, cat: str, lo: datetime, hi: datetime) -> list[Check]:
    """LAG finds holes (step > 1) and repeated offsets (step = 0) per partition."""
    out = []
    for table in ("trades_raw", "quotes_raw"):
        row = spark.sql(f"""
            WITH steps AS (
              SELECT kafka_partition,
                     kafka_offset - lag(kafka_offset) OVER (
                       PARTITION BY kafka_partition ORDER BY kafka_offset) AS step
              FROM {cat}.bronze.{table} WHERE {between("kafka_ts", lo, hi)}
            )
            SELECT count(*) AS records, count(DISTINCT kafka_partition) AS partitions,
                   coalesce(sum(CASE WHEN step > 1 THEN step - 1 END), 0) AS missing,
                   count(CASE WHEN step = 0 THEN 1 END) AS repeated
            FROM steps""").first()
        assert row is not None
        out.append(
            Check(
                f"bronze.{table}: Kafka offsets without holes or repeats",
                row.records > 0 and row.missing == 0 and row.repeated == 0,
                f"{row.records:,} records in {row.partitions} partitions, "
                f"{row.missing:,} missing, {row.repeated:,} repeated",
            )
        )
    return out


def trade_checks(spark: SparkSession, cat: str, lo: datetime, hi: datetime) -> list[Check]:
    lost = spark.sql(f"""
        SELECT count(*) AS trades, count(CASE WHEN s.trade_id IS NULL THEN 1 END) AS lost
        FROM (SELECT DISTINCT symbol, trade_id FROM {cat}.bronze.trades_raw
              WHERE decode_ok AND {between("trade_time", lo, hi)}) b
        LEFT JOIN (SELECT symbol, trade_id FROM {cat}.silver.trades
                   WHERE {between("trade_time", lo, hi)}) s
          ON b.symbol = s.symbol AND b.trade_id = s.trade_id""").first()
    twice = spark.sql(f"""
        SELECT coalesce(sum(n), 0) AS n_rows, count(CASE WHEN n > 1 THEN 1 END) AS duplicates
        FROM (SELECT count(*) AS n FROM {cat}.silver.trades
              WHERE {between("trade_time", lo, hi)} GROUP BY symbol, trade_id)""").first()
    assert lost is not None and twice is not None
    return [
        Check(
            "every bronze trade is in silver",
            lost.trades > 0 and lost.lost == 0,
            f"{lost.trades:,} trades, {lost.lost:,} not in silver",
        ),
        Check(
            "silver.trades: no duplicate (symbol, trade_id)",
            twice.n_rows > 0 and twice.duplicates == 0,
            f"{twice.n_rows:,} rows, {twice.duplicates:,} duplicate keys",
        ),
    ]


def silver_counts(spark: SparkSession, cat: str, lo: datetime, hi: datetime, extra: str) -> Counts:
    rows = spark.sql(f"""
        SELECT symbol, unix_timestamp(date_trunc('MINUTE', trade_time)) AS ts, count(*) AS n
        FROM {cat}.silver.trades WHERE {between("trade_time", lo, hi)} {extra}
        GROUP BY 1, 2""").collect()
    return {(r.symbol, int(r.ts)): int(r.n) for r in rows}


def gold_counts(spark: SparkSession, cat: str, lo: datetime, hi: datetime) -> Counts:
    rows = spark.sql(f"""
        SELECT symbol, unix_timestamp(window_start) AS ts, trade_count AS n
        FROM {cat}.gold.ohlcv_1m WHERE {between("window_start", lo, hi)}""").collect()
    return {(r.symbol, int(r.ts)): int(r.n) for r in rows}


def clickhouse_counts(client: Any, lo: datetime, hi: datetime) -> Counts:
    rows = client.query(
        "SELECT symbol, toUnixTimestamp(toStartOfMinute(trade_time)) AS ts, count() AS n "
        "FROM md.trades FINAL "
        f"WHERE trade_time >= fromUnixTimestamp({int(lo.timestamp())}) "
        f"AND trade_time < fromUnixTimestamp({int(hi.timestamp())}) GROUP BY symbol, ts"
    ).result_rows
    return {(symbol, int(ts)): int(n) for symbol, ts, n in rows}


def same(name: str, expected: Counts, actual: Counts) -> Check:
    keys = expected.keys() | actual.keys()
    wrong = sorted(k for k in keys if expected.get(k) != actual.get(k))
    detail = f"{len(expected):,} symbol-minutes, {sum(expected.values()):,} trades"
    if wrong:
        symbol, ts = wrong[0]
        detail += (
            f"; {len(wrong)} differ, first {symbol} at {ts}: "
            f"{expected.get(wrong[0])} vs {actual.get(wrong[0])}"
        )
    return Check(name, bool(expected) and not wrong, detail)


def checks(
    spark: SparkSession, client: Any, settings: Settings, lo: datetime, hi: datetime
) -> list[Check]:
    cat = settings.iceberg_catalog
    out = offset_checks(spark, cat, lo, hi) + trade_checks(spark, cat, lo, hi)
    silver = silver_counts(spark, cat, lo, hi, "")
    out.append(same("gold.ohlcv_1m trade_count = silver", silver, gold_counts(spark, cat, lo, hi)))
    # Dumps are loaded into the lakehouse only, ClickHouse never sees them.
    live = silver_counts(spark, cat, lo, hi, "AND source <> 'dump'")
    out.append(same("ClickHouse md.trades FINAL = silver", live, clickhouse_counts(client, lo, hi)))
    return out


def main(argv: list[str] | None = None) -> int:
    from csl.quality.verify_serving import clickhouse_client  # noqa: PLC0415
    from csl.streaming.session import build_session  # noqa: PLC0415

    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--from", dest="lo", type=parse_time, required=True)
    parser.add_argument("--to", dest="hi", type=parse_time, required=True)
    args = parser.parse_args(argv)
    if args.lo.second or args.hi.second or args.lo >= args.hi:
        parser.error("--from and --to must be whole minutes, --from first")
    settings = get_settings()
    client = clickhouse_client(settings)
    spark = build_session(settings, "csl-drill-proof", {"spark.master": "local[2]"})
    try:
        title = f"drill-proof {args.lo:%Y-%m-%d %H:%M} .. {args.hi:%H:%M} UTC"
        text, code = report(title, checks(spark, client, settings, args.lo, args.hi))
    finally:
        spark.stop()
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main())
