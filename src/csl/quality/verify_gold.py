"""`make verify-gold`: is Iceberg gold complete, unique and equal to a recount from silver?

1. No duplicate (symbol, window_start) in any gold table (last 24 h).
2. Every configured symbol has 1m candles in the last hour.
3. For a few random final 1m candles of the last hour, OHLCV equals an independent recount
   from silver.trades. The recount uses row_number() instead of gold's min_by/max_by, so a bug
   in one formulation does not hide in both.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, Any

from csl.common.config import Settings, get_settings
from csl.quality.checks import Check, diff_rows, missing_symbols, report

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

GOLD = ("ohlcv_1m", "ohlcv_5m", "spread_1m", "anomalies_1m")
FIELDS = (
    "open",
    "high",
    "low",
    "close",
    "volume",
    "trade_count",
    "first_trade_id",
    "last_trade_id",
)
SAMPLES = 5

RECOUNT = """
WITH t AS (
  SELECT symbol, trade_id, price, qty, trade_time,
         date_trunc('MINUTE', trade_time) AS window_start,
         row_number() OVER (PARTITION BY symbol, date_trunc('MINUTE', trade_time)
                            ORDER BY trade_time, trade_id) AS rn_first,
         row_number() OVER (PARTITION BY symbol, date_trunc('MINUTE', trade_time)
                            ORDER BY trade_time DESC, trade_id DESC) AS rn_last
  FROM {cat}.silver.trades
  WHERE symbol = '{symbol}'
    AND trade_time >= TIMESTAMP '{start}' AND trade_time < TIMESTAMP '{start}' + INTERVAL 1 MINUTE
)
SELECT symbol, window_start,
       max(CASE WHEN rn_first = 1 THEN price END) AS open,
       max(price) AS high, min(price) AS low,
       max(CASE WHEN rn_last = 1 THEN price END) AS close,
       sum(qty) AS volume, count(*) AS trade_count,
       max(CASE WHEN rn_first = 1 THEN trade_id END) AS first_trade_id,
       max(CASE WHEN rn_last = 1 THEN trade_id END) AS last_trade_id
FROM t GROUP BY symbol, window_start
"""


def _keyed(rows: list[Any]) -> dict[tuple[str, Any], dict[str, Any]]:
    return {(r["symbol"], r["window_start"]): {f: r[f] for f in FIELDS} for r in rows}


def checks(spark: SparkSession, settings: Settings) -> list[Check]:
    cat = settings.iceberg_catalog
    out: list[Check] = []
    for table in GOLD:
        dupes = spark.sql(
            f"SELECT symbol, window_start FROM {cat}.gold.{table} "
            "WHERE window_start >= current_timestamp() - INTERVAL 24 HOURS "
            "GROUP BY 1, 2 HAVING count(*) > 1"
        ).count()
        out.append(Check(f"unique gold.{table}", dupes == 0, f"{dupes} duplicate keys (24 h)"))

    recent = spark.sql(
        f"SELECT DISTINCT symbol FROM {cat}.gold.ohlcv_1m "
        "WHERE window_start >= current_timestamp() - INTERVAL 1 HOUR"
    ).collect()
    missing = missing_symbols(settings.symbols, [r["symbol"] for r in recent])
    out.append(
        Check(
            "symbols in gold.ohlcv_1m (1 h)",
            not missing,
            f"{len(recent)} present" + (f", missing {missing}" if missing else ""),
        )
    )

    sample = spark.sql(
        f"SELECT symbol, window_start, {', '.join(FIELDS)} FROM {cat}.gold.ohlcv_1m "
        "WHERE is_final AND window_start >= current_timestamp() - INTERVAL 1 HOUR "
        f"ORDER BY rand() LIMIT {SAMPLES}"
    ).collect()
    expected: dict[tuple[str, Any], dict[str, Any]] = {}
    for r in sample:
        expected |= _keyed(
            spark.sql(
                RECOUNT.format(cat=cat, symbol=r["symbol"], start=r["window_start"].isoformat(" "))
            ).collect()
        )
    problems = diff_rows(expected, _keyed(sample), FIELDS)
    out.append(
        Check(
            "gold.ohlcv_1m = recount from silver",
            bool(sample) and not problems,
            f"{len(sample)} random final candles"
            + (f"; {problems[:5]}" if problems else "")
            + ("" if sample else "; no final candles in the last hour"),
        )
    )
    return out


def main() -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    spark = build_session(settings, "csl-verify-gold", {"spark.master": "local[2]"})
    try:
        text, code = report("verify-gold", checks(spark, settings))
    finally:
        spark.stop()
    print(text)
    return code


if __name__ == "__main__":
    sys.exit(main())
