"""Batch jobs may only write trades the live stream has already passed.

silver.trades is filled by `MERGE ... WHEN NOT MATCHED THEN INSERT`. Iceberg commits that as an
append, and appends never conflict: if the stream and a batch job merge the same new trade at
the same moment, both insert it. So a batch job must stay behind the stream, where everything
the stream will ever insert is already visible to the job's MERGE."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

MARGIN = timedelta(minutes=5)


class TooCloseToStreamError(ValueError):
    pass


def check_behind(end: datetime, stream_position: datetime | None) -> None:
    if stream_position is None:
        return  # no live trades at all: nothing to race with
    limit = stream_position - MARGIN
    if end > limit:
        raise TooCloseToStreamError(
            f"range ends {end:%Y-%m-%d %H:%M:%S} UTC but the live stream has only reached "
            f"{stream_position:%Y-%m-%d %H:%M:%S}; use an end before {limit:%Y-%m-%d %H:%M:%S}"
        )


def stream_position(spark: SparkSession, silver_trades: str) -> datetime | None:
    """Newest live trade in silver. Rows from dumps say nothing about the stream."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    row = (
        spark.table(silver_trades)
        .where(F.col("source") != "dump")
        .agg(F.max(F.unix_micros("trade_time")).alias("m"))
        .first()
    )
    if row is None or row["m"] is None:
        return None
    return datetime.fromtimestamp(int(row["m"]) / 1_000_000, UTC)
