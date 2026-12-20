"""Silver data-quality rules as Spark column expressions.

Each function returns a column that is NULL for a valid row and otherwise names the first
rule the row breaks. Rejected rows go to silver.*_rejected with that reason; they are never
silently dropped.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column

# Prices and quantities must fit DECIMAL(18,8) (10 integer digits) so that price * qty is exact
# in DECIMAL(37,16). The largest live values (BTC price ~1e5, meme-coin qty ~1e8) are far below.
MAX_VALUE = 10**10
MAX_FUTURE_S = 60


def _bad_amount(c: Column) -> Column:
    from pyspark.sql import functions as F  # noqa: PLC0415

    return c.isNull() | (c <= F.lit(0)) | (c >= F.lit(MAX_VALUE))


def trade_reject_reason(
    symbols: Iterable[str], max_age_s: int, now: Column | None = None
) -> Column:
    """Expects columns symbol, trade_id, price, qty, trade_time."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    now = now if now is not None else F.current_timestamp()
    allowed = [s.upper() for s in symbols]
    t = F.col("trade_time")
    return (
        F.when(F.col("symbol").isNull() | F.col("trade_id").isNull(), F.lit("missing_key"))
        .when(~F.col("symbol").isin(allowed), F.lit("unknown_symbol"))
        .when(_bad_amount(F.col("price")), F.lit("price_out_of_range"))
        .when(_bad_amount(F.col("qty")), F.lit("qty_out_of_range"))
        .when(t.isNull(), F.lit("missing_trade_time"))
        .when(t < now - F.expr(f"INTERVAL {max_age_s} SECONDS"), F.lit("trade_too_old"))
        .when(t > now + F.expr(f"INTERVAL {MAX_FUTURE_S} SECONDS"), F.lit("trade_in_future"))
    )


def quote_reject_reason(symbols: Iterable[str]) -> Column:
    """Expects columns symbol, update_id, bid_px, bid_qty, ask_px, ask_qty, ingest_ts.

    A zero quantity is allowed (an emptied level); a crossed or locked book (bid >= ask) is not
    a tradable top of book and is rejected.
    """
    from pyspark.sql import functions as F  # noqa: PLC0415

    allowed = [s.upper() for s in symbols]

    def bad_qty(c: Column) -> Column:
        return c.isNull() | (c < F.lit(0)) | (c >= F.lit(MAX_VALUE))

    return (
        F.when(F.col("symbol").isNull() | F.col("update_id").isNull(), F.lit("missing_key"))
        .when(~F.col("symbol").isin(allowed), F.lit("unknown_symbol"))
        .when(_bad_amount(F.col("bid_px")), F.lit("bid_out_of_range"))
        .when(_bad_amount(F.col("ask_px")), F.lit("ask_out_of_range"))
        .when(bad_qty(F.col("bid_qty")) | bad_qty(F.col("ask_qty")), F.lit("qty_out_of_range"))
        .when(F.col("bid_px") >= F.col("ask_px"), F.lit("crossed_book"))
        .when(F.col("ingest_ts").isNull(), F.lit("missing_ingest_ts"))
    )
