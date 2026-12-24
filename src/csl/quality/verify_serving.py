"""`make verify-serving`: does ClickHouse agree with the lakehouse?

1. md.kafka_errors is empty (every Kafka message parsed), apart from messages sent by a drill.
2. md.trades FINAL has rows for every symbol in the last hour.
3. Each gold table in ClickHouse (FINAL) equals its Iceberg original for final windows that
   closed 5-65 minutes ago (the 5 minutes give the gold sink time to deliver). `--hours` looks
   further back.
4. Two independent paths agree: trades counted per minute in md.trades FINAL (ClickHouse read
   Kafka itself) equal gold trade_count (Kafka -> Spark bronze -> silver -> gold). Trades a
   daily dump added are taken off the gold side: they never went through Kafka (ADR 0010).

Windows are keyed by Unix seconds on both sides, so time-zone handling of the two clients
cannot cause false mismatches.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from csl.common.config import Settings, get_settings
from csl.quality.checks import Check, diff_rows, missing_symbols, report

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client
    from pyspark.sql import SparkSession

OHLCV = ("open", "high", "low", "close", "volume", "trade_count")
SPREAD = ("avg_spread_bps", "min_spread_bps", "max_spread_bps", "avg_spread", "update_count")
# table -> (compared columns, window length in seconds). All four, because on 2026-12-23 rows were
# missing in more tables than the one that was compared. An anomaly row has no is_final.
SERVED = {
    "ohlcv_1m": (OHLCV, 60),
    "ohlcv_5m": (OHLCV, 300),
    "spread_1m": (SPREAD, 60),
    "anomalies_1m": (("close", "volume", "is_anomaly"), 60),
}
# Closed windows only, and old enough for the gold sink to have delivered them.
SETTLE = timedelta(minutes=5)
# Comparing nothing proves nothing, so it stays a failure, but a new user must see why.
TOO_EARLY = "; nothing to compare yet, a fresh stack needs about 12 minutes"

# `make drill-poison-pill` puts this text into every bad message it sends.
DRILL_MARK = "csl-drill"
KAFKA_ERRORS = (
    f"SELECT countIf(position(raw_message, '{DRILL_MARK}') = 0), "
    f"countIf(position(raw_message, '{DRILL_MARK}') > 0) FROM md.kafka_errors"
)

Keyed = dict[tuple[str, int], dict[str, Any]]


def _ch_keyed(client: Client, sql: str) -> Keyed:
    out: Keyed = {}
    for r in client.query(sql).named_results():
        out[(r["symbol"], int(r["ts"]))] = r
    return out


def bounds(now: datetime, hours: int = 1) -> tuple[int, int]:
    """[lo, hi) in Unix seconds, minute-aligned, computed once so that Spark and ClickHouse
    compare exactly the same windows."""
    hi = int((now - SETTLE).timestamp()) // 60 * 60
    return hi - hours * 3600, hi


def compare(
    spark: SparkSession, client: Client, catalog: str, table: str, lo: int, hi: int
) -> tuple[Check, Keyed]:
    fields, seconds = SERVED[table]
    cols = ", ".join(fields)
    final = "" if table == "anomalies_1m" else "is_final AND "
    served = _ch_keyed(
        client,
        f"SELECT symbol, toUnixTimestamp(window_start) AS ts, {cols} FROM md.{table} FINAL "
        f"WHERE {final}ts >= {lo} AND ts + {seconds} <= {hi}",
    )
    rows = spark.sql(
        f"SELECT symbol, unix_timestamp(window_start) AS ts, {cols} FROM {catalog}.gold.{table} "
        f"WHERE {final}window_start >= timestamp_seconds({lo}) "
        f"AND window_start <= timestamp_seconds({hi - seconds})"
    ).collect()
    gold: Keyed = {(r["symbol"], int(r["ts"])): r.asDict() for r in rows}
    problems = diff_rows(gold, served, fields)
    detail = f"{len(gold)} gold windows, {len(served)} served" + (
        f"; {len(problems)} differences, first: {problems[:3]}" if problems else ""
    )
    if not gold and not served:
        detail += TOO_EARLY
    return Check(f"md.{table} FINAL = gold.{table}", bool(gold) and not problems, detail), gold


def checks(
    spark: SparkSession,
    client: Client,
    settings: Settings,
    now: datetime | None = None,
    hours: int = 1,
) -> list[Check]:
    lo, hi = bounds(now or datetime.now(UTC), hours)
    out: list[Check] = []
    errors, drills = client.query(KAFKA_ERRORS).result_rows[0]
    detail = f"{errors} rows" + (f" ({drills} more from drills)" if drills else "")
    out.append(Check("md.kafka_errors empty", errors == 0, detail))

    seen = client.query(
        "SELECT DISTINCT symbol FROM md.trades FINAL WHERE trade_time >= now() - INTERVAL 1 HOUR"
    ).result_rows
    missing = missing_symbols(settings.symbols, [r[0] for r in seen])
    out.append(
        Check(
            "symbols in md.trades (1 h)",
            not missing,
            f"{len(seen)} present" + (f", missing {missing}" if missing else ""),
        )
    )

    gold: dict[str, Keyed] = {}
    for table in SERVED:
        check, gold[table] = compare(spark, client, settings.iceberg_catalog, table, lo, hi)
        out.append(check)

    counted = _ch_keyed(
        client,
        "SELECT symbol, toUnixTimestamp(toStartOfMinute(trade_time)) AS ts, "
        "toInt64(count()) AS trade_count FROM md.trades FINAL "
        f"WHERE trade_time >= fromUnixTimestamp({lo}) AND trade_time < fromUnixTimestamp({hi}) "
        "GROUP BY symbol, ts",
    )
    dump = {
        (r["symbol"], int(r["ts"])): int(r["n"])
        for r in spark.sql(
            "SELECT symbol, unix_timestamp(date_trunc('MINUTE', trade_time)) AS ts, count(*) AS n "
            f"FROM {settings.iceberg_catalog}.silver.trades WHERE source = 'dump' "
            f"AND trade_time >= timestamp_seconds({lo}) AND trade_time < timestamp_seconds({hi}) "
            "GROUP BY 1, 2"
        ).collect()
    }
    problems = diff_rows(without_dump(gold["ohlcv_1m"], dump), counted, ["trade_count"])
    out.append(
        Check(
            "trades per minute: ClickHouse (Kafka) = gold (Spark)",
            bool(counted) and not problems,
            f"{len(counted)} minute-symbol pairs"
            + (f", {sum(dump.values()):,} dump trades left out" if dump else "")
            + (f"; {len(problems)} differences, first: {problems[:3]}" if problems else "")
            + ("" if counted else TOO_EARLY),
        )
    )
    return out


def without_dump(gold: Keyed, dump: dict[tuple[str, int], int]) -> Keyed:
    """Trade counts as Kafka delivered them. A minute that only the dump knows disappears."""
    live = {k: int(r["trade_count"]) - dump.get(k, 0) for k, r in gold.items()}
    return {k: {"trade_count": n} for k, n in live.items() if n}


def clickhouse_client(settings: Settings) -> Client:
    import clickhouse_connect  # noqa: PLC0415 - only the Spark image installs it

    return clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_http_port,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
        database="md",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--hours", type=int, default=1, help="how far back to compare")
    hours = parser.parse_args().hours
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    client = clickhouse_client(settings)
    spark = build_session(settings, "csl-verify-serving", {"spark.master": "local[2]"})
    try:
        text, code = report("verify-serving", checks(spark, client, settings, hours=hours))
    finally:
        spark.stop()
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main())
