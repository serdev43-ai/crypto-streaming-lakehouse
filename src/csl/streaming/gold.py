"""Silver → gold: per-minute candles, spreads and anomaly flags (ADR 0008).

No stateful streaming aggregation. Each micro-batch of new silver rows only says which
(symbol, window) pairs changed; those windows are recomputed from the silver table and written
with MERGE (update if present, insert if not). Consequences:
- no state store to size in a 2.5 GiB container;
- a late trade recomputes its window instead of being dropped behind a watermark;
- replaying a batch writes the same values again (idempotent);
- `csl.batch.reaggregate_late` reuses the same functions for any time range.

Finality: `is_final = window_end <= watermark`, watermark = newest event time in the batch
minus LATE_THRESHOLD_S. Once final, a window stays final (the MERGE source ORs in the stored
flag). A final window whose values change later counts as a revision (Prometheus counter).
The last batch that touches a window usually ends less than 30 s after the window does, so
each batch also closes windows that no new row touched but that the watermark has passed.

Anomalies are evaluated on the driver for final 1m candles that have no anomaly row yet, one
minute behind the watermark so the matching spread minute is usually written already.

The same rows go to the optional serving sink (ClickHouse, ReplacingMergeTree on updated_at,
ADR 0009) BEFORE each Iceberg MERGE. Iceberg decides what is still to do: which windows are open,
which candles have no anomaly row. If the MERGE came first and the driver died before the sink,
the retry would find nothing to do and ClickHouse would never get those rows. This way round the
retry sends them again, and ClickHouse replaces the first copy.
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from csl.common.config import Settings
from csl.common.logging import get_logger
from csl.quality import anomaly
from csl.streaming.silver import incremental_stream

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, Row, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

log = get_logger(__name__)

# (gold table short name, rows) → None. Rows are dicts with Decimal / datetime values.
Sink = Callable[[str, list[dict[str, Any]]], None]
OnBatch = Callable[[str, dict[str, int]], None]

US = 1_000_000
# Evaluate anomalies this far behind the watermark, so the spread of that minute exists.
ANOMALY_DELAY_S = 60
# Candles without an anomaly row are looked for this far back (covers missed batches).
ANOMALY_LOOKBACK_S = 3600
# History read per evaluation: enough for 30 candles even with some quiet minutes.
ANOMALY_HISTORY_S = 2 * 3600

OHLCV_VALUES = [
    "open",
    "high",
    "low",
    "close",
    "volume",
    "quote_volume",
    "vwap",
    "trade_count",
    "taker_buy_volume",
    "first_trade_id",
    "last_trade_id",
]
SPREAD_VALUES = [
    "avg_spread_bps",
    "min_spread_bps",
    "max_spread_bps",
    "avg_spread",
    "update_count",
    "last_mid",
]
ANOMALY_SCHEMA = (
    "symbol:string, window_start:timestamp, close:decimal(28,8), log_return:double, "
    "return_z:double, volume:decimal(38,8), median_volume:double, volume_ratio:double, "
    "spread_bps:double, spread_p99_bps:double, history_candles:int, is_price_anomaly:boolean, "
    "is_volume_anomaly:boolean, is_spread_anomaly:boolean, is_anomaly:boolean, "
    "updated_at:timestamp"
)


@dataclass(frozen=True)
class GoldTables:
    silver_trades: str
    silver_quotes: str
    ohlcv_1m: str
    ohlcv_5m: str
    spread_1m: str
    anomalies_1m: str

    @classmethod
    def for_catalog(cls, catalog: str) -> GoldTables:
        return cls(
            f"{catalog}.silver.trades",
            f"{catalog}.silver.quotes",
            f"{catalog}.gold.ohlcv_1m",
            f"{catalog}.gold.ohlcv_5m",
            f"{catalog}.gold.spread_1m",
            f"{catalog}.gold.anomalies_1m",
        )


def floor_us(ts_us: int, seconds: int) -> int:
    """Start of the `seconds`-long window holding `ts_us` (microseconds since the epoch)."""
    step = seconds * US
    return ts_us - ts_us % step


def window_start(col: str, seconds: int) -> Column:
    from pyspark.sql import functions as F  # noqa: PLC0415

    step = seconds * US
    return F.timestamp_micros(F.unix_micros(F.col(col)) - F.unix_micros(F.col(col)) % F.lit(step))


def _window_end(seconds: int) -> Column:
    from pyspark.sql import functions as F  # noqa: PLC0415

    return F.timestamp_micros(F.unix_micros("window_start") + F.lit(seconds * US))


def ohlcv(trades: DataFrame, seconds: int) -> DataFrame:
    """Silver trades → one candle per (symbol, window). Ordering key (trade_time, trade_id)
    makes open/close deterministic even when two trades share a millisecond."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    order = F.struct("trade_time", "trade_id")
    agg = (
        trades.withColumn("window_start", window_start("trade_time", seconds))
        .groupBy("symbol", "window_start")
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("qty").cast("decimal(38,8)").alias("volume"),
            F.sum("quote_qty").cast("decimal(38,16)").alias("quote_volume"),
            F.count(F.lit(1)).alias("trade_count"),
            # buyer_is_maker = false ⇒ the buyer was the taker (aggressive buy).
            F.sum(F.when(~F.col("buyer_is_maker"), F.col("qty")).otherwise(F.lit(0)))
            .cast("decimal(38,8)")
            .alias("taker_buy_volume"),
            F.min_by("trade_id", order).alias("first_trade_id"),
            F.max_by("trade_id", order).alias("last_trade_id"),
        )
    )
    return agg.select(
        "symbol",
        "window_start",
        _window_end(seconds).alias("window_end"),
        *OHLCV_VALUES[:6],
        # DQ guarantees qty > 0, so volume > 0. Spark keeps 8 decimals here (half-up).
        (F.col("quote_volume") / F.col("volume")).cast("decimal(38,8)").alias("vwap"),
        *OHLCV_VALUES[7:],
    )


def spread(quotes: DataFrame, seconds: int = 60) -> DataFrame:
    """Silver quotes → spread statistics per (symbol, minute of ingest_ts)."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    return (
        quotes.withColumn("window_start", window_start("ingest_ts", seconds))
        .groupBy("symbol", "window_start")
        .agg(
            F.avg("spread_bps").cast("decimal(18,6)").alias("avg_spread_bps"),
            F.min("spread_bps").alias("min_spread_bps"),
            F.max("spread_bps").alias("max_spread_bps"),
            F.avg("spread").cast("decimal(29,8)").alias("avg_spread"),
            F.count(F.lit(1)).alias("update_count"),
            F.max_by("mid", F.struct("ingest_ts", "update_id")).alias("last_mid"),
        )
        .select("symbol", "window_start", _window_end(seconds).alias("window_end"), *SPREAD_VALUES)
    )


def with_finality(df: DataFrame, watermark_us: int, updated_at: datetime) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: PLC0415

    return df.withColumn(
        "is_final", F.col("window_end") <= F.timestamp_micros(F.lit(watermark_us))
    ).withColumn("updated_at", F.lit(updated_at))


@dataclass(frozen=True)
class MergeResult:
    rows: list[dict[str, Any]]  # everything written: recomputed windows, then closed ones
    revisions: int
    closed: int = 0


def local_frame(spark: SparkSession, rows: list[dict[str, Any]], struct: str) -> DataFrame:
    """A few driver-side rows as a DataFrame, parsed by the JVM from one JSON literal.

    `createDataFrame(list)` sends the rows through Python worker processes; five of them
    (250 MiB) pushed the container over its memory limit. Decimals and timestamps travel as
    strings, so nothing passes through float."""
    payload = json.dumps(rows, default=str)
    return spark.sql(
        f"SELECT inline(from_json(:rows, 'array<{struct}>', map('mode', 'FAILFAST')))",
        args={"rows": payload},
    )


def is_commit_conflict(exc: Exception) -> bool:
    """Another writer changed the same files between this MERGE's read and its commit."""
    text = str(exc)
    return any(
        marker in text
        for marker in ("CommitFailedException", "ValidationException", "Found conflicting files")
    )


def merge_with_retry(
    spark: SparkSession, statement: str, attempts: int = 4, pause_s: float = 1.0
) -> None:
    """The stream and the batch jobs both MERGE into gold, and a MERGE rewrites whole files, so
    Iceberg rejects the later commit even if the rows differ. A rejected commit wrote nothing;
    running the statement again plans against the new snapshot. Without the retry a scheduled
    re-aggregation could stop the streaming driver. Maintenance uses it for the same reason."""
    for attempt in range(1, attempts + 1):
        try:
            spark.sql(statement)
            return
        except Exception as exc:
            if attempt == attempts or not is_commit_conflict(exc):
                raise
            log.warning("commit_conflict_retry", attempt=attempt, error=str(exc)[:200])
            time.sleep(pause_s * attempt)


def merge_windows(
    spark: SparkSession,
    source: DataFrame,
    target: str,
    values: list[str],
    lo_us: int,
    hi_us: int,
    close_before: tuple[int, datetime] | None = None,
    sink: Sink | None = None,
) -> MergeResult:
    """Upsert recomputed windows. `lo_us..hi_us` bounds window_start on both sides so Iceberg
    only reads the target files that can match (same pruning idea as silver, ADR 0007).

    `close_before` = (watermark_us, updated_at), passed by the stream only: windows still open
    behind that watermark are written too, with is_final = true. Their values are already
    right, because every silver row reaches gold through a batch that recomputed its window."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    columns = source.columns
    existing = (
        spark.table(target)
        .where(
            F.col("window_start").between(
                F.timestamp_micros(F.lit(lo_us)), F.timestamp_micros(F.lit(hi_us))
            )
        )
        .select(
            "symbol",
            "window_start",
            F.col("is_final").alias("t_final"),
            F.struct(*values).alias("t_values"),
        )
    )
    joined = source.join(existing, ["symbol", "window_start"], "left")
    revised = F.coalesce(F.col("t_final"), F.lit(False)) & (F.struct(*values) != F.col("t_values"))
    upsert = joined.select(
        *[
            (F.col("is_final") | F.coalesce(F.col("t_final"), F.lit(False))).alias("is_final")
            if c == "is_final"
            else F.col(c)
            for c in columns
        ],
        revised.alias("_revised"),
    )
    # Collected first: the recomputed windows are few (tens per batch, hundreds on catch-up),
    # and the MERGE source must be plain rows. A view over a DataFrame that reads Iceberg
    # tables fails MERGE planning in Spark 4.1 ("No plan for TableReference").
    collected = upsert.collect()
    revisions = sum(1 for r in collected if r["_revised"])
    rows = [{c: r[c] for c in columns} for r in collected]
    closed: list[dict[str, Any]] = []
    if close_before is not None:
        closed = _open_windows_behind(spark, target, columns, rows, *close_before)
        rows += closed
        lo_us = min([lo_us, *(_epoch_us(r["window_start"]) for r in closed)])
    if rows:
        if sink is not None:
            sink(target.rsplit(".", 1)[-1], rows)  # before the MERGE, see the module docstring
        view = target.replace(".", "_") + "_src"
        schema = upsert.drop("_revised").schema
        local_frame(spark, rows, schema.simpleString()).createOrReplaceTempView(view)
        merge_with_retry(
            spark,
            f"MERGE INTO {target} t USING {view} s "
            "ON t.symbol = s.symbol AND t.window_start = s.window_start "
            f"AND t.window_start BETWEEN timestamp_micros({lo_us}) "
            f"AND timestamp_micros({hi_us}) "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        )
    return MergeResult(rows, revisions, len(closed))


def _epoch_us(naive_utc: datetime) -> int:
    """PySpark returns naive datetimes; the session and process time zone are UTC."""
    return int(naive_utc.replace(tzinfo=UTC).timestamp()) * US


def _open_windows_behind(
    spark: SparkSession,
    target: str,
    columns: list[str],
    recomputed: list[dict[str, Any]],
    watermark_us: int,
    updated_at: datetime,
) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F  # noqa: PLC0415

    keys = {(r["symbol"], r["window_start"]) for r in recomputed}
    stale = (
        spark.table(target)
        .where(
            ~F.col("is_final") & (F.col("window_end") <= F.timestamp_micros(F.lit(watermark_us)))
        )
        .select(*columns)
        .collect()
    )
    now = updated_at.astimezone(UTC).replace(tzinfo=None)
    return [
        {**{c: r[c] for c in columns}, "is_final": True, "updated_at": now}
        for r in stale
        if (r["symbol"], r["window_start"]) not in keys
    ]


def _symbols(keys: DataFrame) -> list[str]:
    return sorted(r["symbol"] for r in keys.select("symbol").distinct().collect())


def recompute_trades(
    spark: SparkSession,
    tables: GoldTables,
    keys_1m: DataFrame,
    lo_us: int,
    hi_us: int,
    watermark_us: int,
    updated_at: datetime,
) -> tuple[DataFrame, DataFrame]:
    """1m and 5m candles for the given (symbol, 1m window_start) keys, from silver.

    The silver read covers whole 5m windows around [lo_us, hi_us], so every affected 1m and
    5m window is recomputed from all of its trades, not only the new ones."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    start = floor_us(lo_us, 300)
    end = floor_us(hi_us, 300) + 300 * US
    trades = spark.table(tables.silver_trades).where(
        F.col("symbol").isin(_symbols(keys_1m))
        & (F.col("trade_time") >= F.timestamp_micros(F.lit(start)))
        & (F.col("trade_time") < F.timestamp_micros(F.lit(end)))
    )
    keys_5m = keys_1m.select("symbol", window_start("window_start", 300).alias("window_start"))
    one = ohlcv(trades, 60).join(keys_1m, ["symbol", "window_start"], "left_semi")
    five = ohlcv(trades, 300).join(keys_5m.distinct(), ["symbol", "window_start"], "left_semi")
    return (
        with_finality(one, watermark_us, updated_at),
        with_finality(five, watermark_us, updated_at),
    )


def recompute_spread(
    spark: SparkSession,
    tables: GoldTables,
    keys_1m: DataFrame,
    lo_us: int,
    hi_us: int,
    watermark_us: int,
    updated_at: datetime,
) -> DataFrame:
    from pyspark.sql import functions as F  # noqa: PLC0415

    quotes = spark.table(tables.silver_quotes).where(
        F.col("symbol").isin(_symbols(keys_1m))
        & (F.col("ingest_ts") >= F.timestamp_micros(F.lit(floor_us(lo_us, 60))))
        & (F.col("ingest_ts") < F.timestamp_micros(F.lit(floor_us(hi_us, 60) + 60 * US)))
    )
    one = spread(quotes).join(keys_1m, ["symbol", "window_start"], "left_semi")
    return with_finality(one, watermark_us, updated_at)


def _as_float(value: Any) -> float | None:
    return None if value is None else float(value)


def evaluate_anomalies(
    spark: SparkSession,
    tables: GoldTables,
    symbols: list[str],
    watermark_us: int,
    settings: Settings,
    updated_at: datetime,
    sink: Sink | None = None,
) -> list[dict[str, Any]]:
    """Score final 1m candles that have no anomaly row yet; returns the new anomaly rows."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    until_us = watermark_us - ANOMALY_DELAY_S * US
    since_us = until_us - ANOMALY_LOOKBACK_S * US
    history_us = since_us - ANOMALY_HISTORY_S * US

    def ts(us: int) -> Column:
        return F.timestamp_micros(F.lit(us))

    candles = (
        spark.table(tables.ohlcv_1m)
        .where(
            F.col("symbol").isin(symbols)
            & F.col("is_final")
            & (F.col("window_start") >= ts(history_us))
            & (F.col("window_end") <= ts(until_us))
        )
        .select("symbol", "window_start", "close", "volume")
        .collect()
    )
    done = {
        (r["symbol"], r["window_start"])
        for r in spark.table(tables.anomalies_1m)
        .where(F.col("symbol").isin(symbols) & (F.col("window_start") >= ts(since_us)))
        .select("symbol", "window_start")
        .collect()
    }
    spreads = (
        spark.table(tables.spread_1m)
        .where(
            F.col("symbol").isin(symbols)
            & (F.col("window_start") >= ts(since_us - anomaly.SPREAD_HISTORY_MINUTES * 60 * US))
            & (F.col("window_start") < ts(until_us))
        )
        .select("symbol", "window_start", "avg_spread_bps")
        .collect()
    )

    by_symbol: dict[str, list[Row]] = defaultdict(list)
    for r in sorted(candles, key=lambda r: (r["symbol"], r["window_start"])):
        by_symbol[r["symbol"]].append(r)
    spread_by: dict[str, list[Row]] = defaultdict(list)
    for r in sorted(spreads, key=lambda r: (r["symbol"], r["window_start"])):
        spread_by[r["symbol"]].append(r)

    since = datetime.fromtimestamp(since_us / US, UTC).replace(tzinfo=None)
    out: list[dict[str, Any]] = []
    for symbol, rows in by_symbol.items():
        sp = spread_by.get(symbol, [])
        for i, cur in enumerate(rows):
            start = cur["window_start"]
            if start < since or (symbol, start) in done:
                continue
            prior = rows[max(0, i - anomaly.HISTORY_CANDLES) : i]
            sp_hist = [float(s["avg_spread_bps"]) for s in sp if s["window_start"] < start]
            sp_now = next((s["avg_spread_bps"] for s in sp if s["window_start"] == start), None)
            score = anomaly.evaluate(
                float(cur["close"]),
                float(cur["volume"]),
                [float(p["close"]) for p in prior],
                [float(p["volume"]) for p in prior],
                _as_float(sp_now),
                sp_hist,
                z_threshold=settings.anomaly_z,
                volume_multiple=settings.anomaly_volume_x,
            )
            out.append(
                {
                    "symbol": symbol,
                    "window_start": start,
                    "close": cur["close"],
                    "log_return": score.log_return,
                    "return_z": score.return_z,
                    "volume": cur["volume"],
                    "median_volume": score.median_volume,
                    "volume_ratio": score.volume_ratio,
                    "spread_bps": score.spread_bps,
                    "spread_p99_bps": score.spread_p99_bps,
                    "history_candles": score.history_candles,
                    "is_price_anomaly": score.is_price_anomaly,
                    "is_volume_anomaly": score.is_volume_anomaly,
                    "is_spread_anomaly": score.is_spread_anomaly,
                    "is_anomaly": score.is_anomaly,
                    "updated_at": updated_at.replace(tzinfo=None),
                }
            )
    if out:
        if sink is not None:
            sink("anomalies_1m", out)  # before the MERGE, see the module docstring
        view = "gold_anomalies_src"
        local_frame(spark, out, f"struct<{ANOMALY_SCHEMA}>").createOrReplaceTempView(view)
        merge_with_retry(
            spark,
            f"MERGE INTO {tables.anomalies_1m} t USING {view} s "
            "ON t.symbol = s.symbol AND t.window_start = s.window_start "
            f"AND t.window_start >= timestamp_micros({since_us}) "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
        )
    return out


def _batch_bounds(batch: DataFrame, time_col: str) -> tuple[int, int, int] | None:
    from pyspark.sql import functions as F  # noqa: PLC0415

    row = batch.agg(
        F.count(F.lit(1)).alias("n"),
        F.min(F.unix_micros(time_col)).alias("lo"),
        F.max(F.unix_micros(time_col)).alias("hi"),
    ).first()
    if row is None or not row["n"]:
        return None
    return int(row["n"]), int(row["lo"]), int(row["hi"])


def process_trades(
    batch: DataFrame,
    batch_id: int,
    settings: Settings,
    tables: GoldTables,
    sink: Sink | None = None,
    now: datetime | None = None,
) -> dict[str, int]:
    """One micro-batch of new silver trades → gold.ohlcv_1m, ohlcv_5m, anomalies_1m."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    spark = batch.sparkSession
    updated_at = now or datetime.now(UTC)
    # Dump rows are days old. Mixed with live rows they would stretch the recomputed range over
    # days of silver; the backfill job rebuilds gold for its own range (ADR 0010).
    batch = batch.where(F.col("source") != "dump").select("symbol", "trade_time").persist()
    try:
        bounds = _batch_bounds(batch, "trade_time")
        if bounds is None:
            return {"windows_1m": 0, "windows_5m": 0, "closed": 0, "revisions": 0, "anomalies": 0}
        _, lo, hi = bounds
        watermark = hi - settings.late_threshold_s * US
        keys = batch.select("symbol", window_start("trade_time", 60).alias("window_start"))
        keys = keys.distinct().persist()
        one, five = recompute_trades(spark, tables, keys, lo, hi, watermark, updated_at)
        lo5, hi5 = floor_us(lo, 300), floor_us(hi, 300)
        close = (watermark, updated_at)
        r1 = merge_windows(
            spark, one, tables.ohlcv_1m, OHLCV_VALUES, floor_us(lo, 60), hi, close, sink
        )
        r5 = merge_windows(spark, five, tables.ohlcv_5m, OHLCV_VALUES, lo5, hi5, close, sink)
        symbols = sorted({r["symbol"] for r in r1.rows})  # recomputed and just closed
        keys.unpersist()
    finally:
        batch.unpersist()
    anomalies = evaluate_anomalies(spark, tables, symbols, watermark, settings, updated_at, sink)
    counts = {
        "windows_1m": len(r1.rows) - r1.closed,
        "windows_5m": len(r5.rows) - r5.closed,
        "closed": r1.closed + r5.closed,
        "revisions": r1.revisions + r5.revisions,
        "anomalies": sum(1 for a in anomalies if a["is_anomaly"]),
        "watermark_us": watermark,
    }
    log.info("gold_trades_batch", batch_id=batch_id, **counts)
    return counts


def process_quotes(
    batch: DataFrame,
    batch_id: int,
    settings: Settings,
    tables: GoldTables,
    sink: Sink | None = None,
    now: datetime | None = None,
) -> dict[str, int]:
    """One micro-batch of new silver quotes → gold.spread_1m."""
    spark = batch.sparkSession
    updated_at = now or datetime.now(UTC)
    batch = batch.select("symbol", "ingest_ts").persist()
    try:
        bounds = _batch_bounds(batch, "ingest_ts")
        if bounds is None:
            return {"windows_1m": 0, "closed": 0, "revisions": 0}
        _, lo, hi = bounds
        watermark = hi - settings.late_threshold_s * US
        keys = batch.select("symbol", window_start("ingest_ts", 60).alias("window_start"))
        keys = keys.distinct().persist()
        one = recompute_spread(spark, tables, keys, lo, hi, watermark, updated_at)
        result = merge_windows(
            spark,
            one,
            tables.spread_1m,
            SPREAD_VALUES,
            floor_us(lo, 60),
            hi,
            (watermark, updated_at),
            sink,
        )
        keys.unpersist()
    finally:
        batch.unpersist()
    counts = {
        "windows_1m": len(result.rows) - result.closed,
        "closed": result.closed,
        "revisions": result.revisions,
        "watermark_us": watermark,
    }
    log.info("gold_quotes_batch", batch_id=batch_id, **counts)
    return counts


def start(
    spark: SparkSession,
    settings: Settings,
    kind: str,
    sink: Sink | None,
    on_batch: OnBatch | None = None,
) -> StreamingQuery:
    """kind = trades | quotes. One streaming query over the matching silver table."""
    tables = GoldTables.for_catalog(settings.iceberg_catalog)
    source, process = (
        (tables.silver_trades, process_trades)
        if kind == "trades"
        else (tables.silver_quotes, process_quotes)
    )
    name = f"gold_{kind}"

    def handle(batch: DataFrame, batch_id: int) -> None:
        counts = process(batch, batch_id, settings, tables, sink)
        if on_batch is not None:
            on_batch(name, counts)

    return (
        incremental_stream(spark, source, settings.gold_max_rows_per_batch)
        .writeStream.queryName(name)
        .trigger(processingTime=f"{settings.gold_trigger_seconds} seconds")
        .option("checkpointLocation", f"{settings.spark_checkpoint_dir}/{name}")
        .foreachBatch(handle)
        .start()
    )
