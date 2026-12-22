"""`make e2e-latency`: measured end-to-end latency over the last few minutes, per path.

All numbers are event time (exchange trade_time) to "queryable at":
- exchange -> producer: ingest_ts - trade_time (network + WebSocket);
- exchange -> ClickHouse md.trades: ch_inserted_at - trade_time (Kafka engine path);
- exchange -> Iceberg silver: silver_loaded_at - trade_time (bronze + silver micro-batches);
- window close -> final gold candle in ClickHouse: updated_at - window_end of the oldest
  stored version with is_final. Merges keep only the newest version, so this is an upper
  bound (a later recompute can only make updated_at later).

Clocks: trade_time is Binance's clock, the rest are this machine's; skew between them shows up
in the first number and is carried into the others.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from csl.common.config import get_settings

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client
    from pyspark.sql import SparkSession

QUANTILES = (0.5, 0.95, 0.99)


def fmt_ms(values: list[float | None]) -> str:
    return "  ".join(
        f"p{int(q * 100)}={'n/a' if v is None else f'{v:,.0f} ms'}"
        for q, v in zip(QUANTILES, values, strict=True)
    )


def window(column: str, now: str, minutes: int, settle: int = 1) -> str:
    """Select by event time, not load time, so a replay of old data does not distort the
    numbers; `settle` minutes are skipped so rows still in flight are not silently left out."""
    return (
        f"{column} >= {now} - INTERVAL {minutes + settle} MINUTE "
        f"AND {column} < {now} - INTERVAL {settle} MINUTE"
    )


def clickhouse_lines(client: Client, minutes: int) -> list[str]:
    q = ", ".join(str(x) for x in QUANTILES)
    row = client.query(
        f"SELECT count(), quantiles({q})(dateDiff('millisecond', trade_time, ingest_ts)), "
        f"quantiles({q})(dateDiff('millisecond', trade_time, ch_inserted_at)) "
        f"FROM md.trades WHERE {window('trade_time', 'now()', minutes)}"
    ).result_rows[0]
    gold = client.query(
        f"SELECT count(), quantiles({q})(lat) FROM ("
        "  SELECT dateDiff('millisecond', window_end, minIf(updated_at, is_final)) AS lat"
        "  FROM md.ohlcv_1m"
        f"  WHERE {window('window_end', 'now()', minutes, settle=2)}"
        "  GROUP BY symbol, window_start, window_end HAVING countIf(is_final) > 0)"
    ).result_rows[0]
    return [
        f"exchange -> producer          n={row[0]:>8}  {fmt_ms(list(row[1]))}",
        f"exchange -> ClickHouse trades n={row[0]:>8}  {fmt_ms(list(row[2]))}",
        f"window end -> final candle    n={gold[0]:>8}  {fmt_ms(list(gold[1]))} (upper bound)",
    ]


def iceberg_line(spark: SparkSession, catalog: str, minutes: int) -> str:
    qs = ", ".join(str(x) for x in QUANTILES)
    row = spark.sql(
        "SELECT count(*) AS n, percentile_approx("
        "  (unix_micros(silver_loaded_at) - unix_micros(trade_time)) / 1000, "
        f"  array({qs}), 10000) AS p "
        f"FROM {catalog}.silver.trades "
        f"WHERE {window('trade_time', 'current_timestamp()', minutes)}"
    ).first()
    n = 0 if row is None else int(row["n"])
    values = [None] * len(QUANTILES) if row is None or row["p"] is None else list(row["p"])
    return f"exchange -> Iceberg silver    n={n:>8}  {fmt_ms(values)}"


def main(argv: list[str] | None = None) -> int:
    from csl.quality.verify_serving import clickhouse_client  # noqa: PLC0415
    from csl.streaming.session import build_session  # noqa: PLC0415

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--minutes", type=int, default=5)
    args = parser.parse_args(argv)
    settings = get_settings()
    lines = [
        f"e2e latency, last {args.minutes} min, measured {datetime.now(UTC):%Y-%m-%d %H:%M:%S} UTC"
    ]
    lines += clickhouse_lines(clickhouse_client(settings), args.minutes)
    spark = build_session(settings, "csl-latency", {"spark.master": "local[2]"})
    try:
        lines.append(iceberg_line(spark, settings.iceberg_catalog, args.minutes))
    finally:
        spark.stop()
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
