"""Compaction and snapshot expiry must be invisible to the streaming queries."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from csl.batch import maintenance
from csl.batch.lakehouse_trim import RETAIN_LAST_SNAPSHOTS
from csl.streaming.app import bronze_ends
from csl.streaming.silver import incremental_stream

pytestmark = pytest.mark.spark

TABLE = "lake.bronze.trades_raw"


def _append(spark: SparkSession, trade_id: int) -> None:
    spark.sql(
        f"INSERT INTO {TABLE} (kafka_topic, kafka_partition, kafka_offset, symbol, trade_id, "
        f"trade_time) VALUES ('t', 0, {trade_id}, 'BTCUSDT', {trade_id}, "
        "TIMESTAMP '2026-12-20 10:00:00')"
    )


def _drain(spark: SparkSession, checkpoints: Path) -> list[int]:
    """Run the incremental reader to the end of the table; the trade ids it delivered."""
    seen: list[int] = []

    def collect(batch: DataFrame, _batch_id: int) -> None:
        seen.extend(r.trade_id for r in batch.select("trade_id").collect())

    # The production trigger type. availableNow would plan from the table's first snapshot on
    # every start and fail once that one has expired, whatever the checkpoint says.
    query = (
        incremental_stream(spark, TABLE)
        .writeStream.foreachBatch(collect)
        .option("checkpointLocation", str(checkpoints / "silver_trades"))
        .trigger(processingTime="0 seconds")
        .start()
    )
    try:
        query.processAllAvailable()
    finally:
        query.stop()
    return sorted(seen)


def test_the_stream_reads_each_row_once_across_compaction_and_expiry(
    tables: SparkSession, tmp_path: Path
) -> None:
    spark = tables
    for i in range(8):
        _append(spark, i)
    assert _drain(spark, tmp_path) == list(range(8))

    # The query stops, more than RETAIN_LAST_SNAPSHOTS commits arrive, two hours pass. The
    # snapshot it resumes from is now old in every sense, and losing it is fatal.
    for i in range(8, 16):
        _append(spark, i)
    assert maintenance.file_stats(spark, TABLE).files == 16
    later = datetime.now(UTC) + timedelta(hours=2)
    text, failed = maintenance.run(spark, "lake", str(tmp_path), ["bronze.trades_raw"], later)

    assert failed == []
    assert "bronze.trades_raw" in text
    assert maintenance.file_stats(spark, TABLE).files == 1
    assert spark.table(TABLE).count() == 16
    assert _drain(spark, tmp_path) == list(range(8, 16))

    # Once the query has moved on, the old snapshots go.
    _append(spark, 100)
    assert _drain(spark, tmp_path) == [100]
    maintenance.expire_snapshots(spark, "lake", later, str(tmp_path))
    assert spark.table(f"{TABLE}.snapshots").count() == RETAIN_LAST_SNAPSHOTS


def test_expiry_deletes_the_files_that_compaction_replaced(
    tables: SparkSession, tmp_path: Path
) -> None:
    spark = tables
    for i in range(8):
        _append(spark, i)
    location = spark.sql(f"SELECT file_path FROM {TABLE}.files LIMIT 1").collect()[0].file_path
    folder = Path(location.removeprefix("file:")).parent
    later = datetime.now(UTC) + timedelta(hours=2)

    maintenance.run(spark, "lake", str(tmp_path), ["bronze.trades_raw"], later)
    for i in range(RETAIN_LAST_SNAPSHOTS):  # push the pre-compaction snapshots out of retention
        _append(spark, 200 + i)
    maintenance.expire_snapshots(spark, "lake", later, str(tmp_path))

    live = {r.file_path.rsplit("/", 1)[1] for r in spark.table(f"{TABLE}.files").collect()}
    assert {p.name for p in folder.glob("*.parquet")} == live


def test_silver_is_compacted_with_its_sort_order(tables: SparkSession, tmp_path: Path) -> None:
    spark = tables
    for i, symbol in enumerate(["SOLUSDT", "BTCUSDT", "ETHUSDT", "BTCUSDT", "ADAUSDT"]):
        spark.sql(
            f"INSERT INTO lake.silver.trades SELECT '{symbol}', {i}, 1, 1, 1, 'buy', false, "
            "TIMESTAMP '2026-12-20 10:00:00', NULL, TIMESTAMP '2026-12-20 10:00:00', false, "
            "'ws', 'p', 0, 0, current_timestamp()"
        )
    maintenance.run(spark, "lake", str(tmp_path), ["silver.trades"])
    rows = [(r.symbol, r.trade_id) for r in spark.table("lake.silver.trades").collect()]
    assert maintenance.file_stats(spark, "lake.silver.trades").files == 1
    assert rows == sorted(rows)


def test_bronze_knows_the_kafka_offsets_of_a_batch_whose_checkpoint_was_lost(
    tables: SparkSession,
) -> None:
    for offset in (498, 499, 500, 501):
        _append(tables, offset)
    # Partition 0 got two records after the last known offset 500; partition 1 got none.
    assert bronze_ends(tables, TABLE, {"0": 500, "1": 7}) == {"0": 502}
    assert bronze_ends(tables, TABLE, {"0": 502, "1": 7}) == {}
