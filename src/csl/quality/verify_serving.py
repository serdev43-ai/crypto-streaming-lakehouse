"""`make verify-serving`: does ClickHouse agree with the lakehouse?

1. md.kafka_errors is empty (every Kafka message parsed), apart from messages sent by a drill.
2. md.trades FINAL has rows for every symbol in the last hour.
3. md.ohlcv_1m FINAL equals Iceberg gold.ohlcv_1m for final windows that closed 5-65 minutes
   ago (the 5 minutes give the gold sink time to deliver).
4. Two independent paths agree: trades counted per minute in md.trades FINAL (ClickHouse read
   Kafka itself) equal gold trade_count (Kafka -> Spark bronze -> silver -> gold).

Windows are keyed by Unix seconds on both sides, so time-zone handling of the two clients
cannot cause false mismatches.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from csl.common.config import Settings, get_settings
from csl.quality.checks import Check, diff_rows, missing_symbols, report

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client
    from pyspark.sql import SparkSession

FIELDS = ("open", "high", "low", "close", "volume", "trade_count")
# Closed windows only, and old enough for the gold sink to have delivered them.
SETTLE = timedelta(minutes=5)
SPAN = timedelta(hours=1)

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


def bounds(now: datetime) -> tuple[int, int]:
    """[lo, hi) in Unix seconds, minute-aligned, computed once so that Spark and ClickHouse
    compare exactly the same windows."""
    hi = int((now - SETTLE).timestamp()) // 60 * 60
    return hi - int(SPAN.total_seconds()), hi


def checks(
    spark: SparkSession, client: Client, settings: Settings, now: datetime | None = None
) -> list[Check]:
    lo, hi = bounds(now or datetime.now(UTC))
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

    cols = ", ".join(FIELDS)
    served = _ch_keyed(
        client,
        f"SELECT symbol, toUnixTimestamp(window_start) AS ts, {cols} FROM md.ohlcv_1m FINAL "
        f"WHERE is_final AND toUnixTimestamp(window_start) >= {lo} "
        f"AND toUnixTimestamp(window_end) <= {hi}",
    )
    gold_rows = spark.sql(
        f"SELECT symbol, unix_timestamp(window_start) AS ts, {cols} "
        f"FROM {settings.iceberg_catalog}.gold.ohlcv_1m "
        f"WHERE is_final AND unix_timestamp(window_start) >= {lo} "
        f"AND unix_timestamp(window_end) <= {hi}"
    ).collect()
    gold: Keyed = {(r["symbol"], int(r["ts"])): r.asDict() for r in gold_rows}
    problems = diff_rows(gold, served, FIELDS)
    out.append(
        Check(
            "md.ohlcv_1m FINAL = gold.ohlcv_1m",
            bool(gold) and not problems,
            f"{len(gold)} gold windows, {len(served)} served"
            + (f"; {len(problems)} differences, first: {problems[:3]}" if problems else ""),
        )
    )

    counted = _ch_keyed(
        client,
        "SELECT symbol, toUnixTimestamp(toStartOfMinute(trade_time)) AS ts, "
        "toInt64(count()) AS trade_count FROM md.trades FINAL "
        f"WHERE trade_time >= fromUnixTimestamp({lo}) AND trade_time < fromUnixTimestamp({hi}) "
        "GROUP BY symbol, ts",
    )
    problems = diff_rows(gold, counted, ["trade_count"])
    out.append(
        Check(
            "trades per minute: ClickHouse (Kafka) = gold (Spark)",
            bool(gold) and not problems,
            f"{len(counted)} minute-symbol pairs"
            + (f"; {len(problems)} differences, first: {problems[:3]}" if problems else ""),
        )
    )
    return out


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
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    client = clickhouse_client(settings)
    spark = build_session(settings, "csl-verify-serving", {"spark.master": "local[2]"})
    try:
        text, code = report("verify-serving", checks(spark, client, settings))
    finally:
        spark.stop()
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main())
