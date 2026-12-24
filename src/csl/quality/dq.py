"""Scheduled data-quality checks: plain SQL on Iceberg, a threshold each, results kept.

A check is one SQL statement returning one number (`observed`) that must not exceed its
threshold. Results go to gold.dq_results and, if PUSHGATEWAY_URL is set, to Prometheus.

The checks look at settled data (the last full hour, not the current minutes), except
freshness, which is about now.

CLI: python -m csl.quality.dq   (`make dq`), exit code 1 if any check fails.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from prometheus_client import CollectorRegistry, Gauge

from csl.common import pushgateway
from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

SETTLE = timedelta(minutes=5)  # gold is final 60 s after a minute ends; leave room for catch-up


@dataclass(frozen=True)
class DqCheck:
    name: str
    table: str
    sql: str  # returns one row: observed (number), detail (string or NULL)
    threshold: float


@dataclass(frozen=True)
class DqResult:
    check: DqCheck
    observed: float | None
    detail: str
    error: bool = False

    @property
    def ok(self) -> bool:
        """No value means there was nothing to look at, which is itself a failure."""
        if self.error or self.observed is None:
            return False
        return self.observed <= self.check.threshold


def ts(value: datetime) -> str:
    return f"TIMESTAMP '{value.astimezone(UTC):%Y-%m-%d %H:%M:%S}'"


def _duplicates(table: str, key: str, time_col: str, lo: str, hi: str) -> str:
    return (
        "SELECT CAST(coalesce(sum(n - 1), 0) AS DOUBLE) AS observed, "
        "CAST(NULL AS STRING) AS detail "
        f"FROM (SELECT count(*) AS n FROM {table} WHERE {time_col} >= {lo} AND {time_col} < {hi} "
        f"GROUP BY {key} HAVING count(*) > 1)"
    )


def build_checks(settings: Settings, now: datetime) -> list[DqCheck]:
    cat = settings.iceberg_catalog
    trades, quotes = f"{cat}.silver.trades", f"{cat}.silver.quotes"
    candles, bronze = f"{cat}.gold.ohlcv_1m", f"{cat}.bronze.trades_raw"
    hour_end = (now - SETTLE).replace(minute=0, second=0, microsecond=0)
    lo, hi = ts(hour_end - timedelta(hours=1)), ts(hour_end)
    day_lo = ts(hour_end - timedelta(hours=24))
    recent = ts(now - timedelta(hours=2))
    current = ts(now)
    n_symbols = len(settings.symbols)
    age = f"(unix_micros({current}) - unix_micros(max(trade_time))) / 1e6"
    nothing_before_hi = (
        f"(SELECT count(*) FROM (SELECT 1 FROM {trades} WHERE trade_time < {hi} LIMIT 1)) = 0"
    )
    return [
        DqCheck(
            "freshness_market_s",
            "silver.trades",
            f"SELECT CAST({age} AS DOUBLE) AS observed, CAST(max(trade_time) AS STRING) AS detail "
            f"FROM {trades} WHERE trade_time >= {recent}",
            120,
        ),
        # Quiet symbols can go a minute or more without a single trade (docs/data_sources.md),
        # so the per-symbol limit is wider than the market-wide one.
        DqCheck(
            "freshness_slowest_symbol_s",
            "silver.trades",
            "SELECT CASE WHEN count(*) < "
            f"{n_symbols} THEN 7200D ELSE CAST(max(age) AS DOUBLE) END AS observed, "
            "concat(count(*), ' symbols, slowest ', max_by(symbol, age)) AS detail "
            f"FROM (SELECT symbol, {age} AS age FROM {trades} WHERE trade_time >= {recent} "
            "GROUP BY symbol)",
            300,
        ),
        DqCheck(
            "duplicates_silver_trades",
            "silver.trades",
            _duplicates(trades, "symbol, trade_id", "trade_time", day_lo, current),
            0,
        ),
        DqCheck(
            "duplicates_silver_quotes",
            "silver.quotes",
            _duplicates(quotes, "symbol, update_id", "ingest_ts", lo, hi),
            0,
        ),
        DqCheck(
            "duplicates_gold_ohlcv_1m",
            "gold.ohlcv_1m",
            _duplicates(candles, "symbol, window_start", "window_start", day_lo, current),
            0,
        ),
        # Trade ids are contiguous per symbol. Counting from the last id before the hour, not from
        # the first id inside it, also catches an outage at the start of the hour.
        # An hour without any trade fails ("no rows"), except on a stack younger than that hour:
        # its first run would raise a false alert on every new installation.
        DqCheck(
            "trade_id_gap_ratio",
            "silver.trades",
            "SELECT CAST(coalesce(1 - sum(n) / sum(expected), "
            f"IF({nothing_before_hi}, 0, NULL)) AS DOUBLE) AS observed, "
            "coalesce(concat(sum(expected - n), ' of ', sum(expected), ' ids missing'), "
            "'the stack has not run for a full hour yet') AS detail "
            f"FROM (SELECT count_if(trade_time >= {lo}) AS n, max(trade_id) - "
            f"coalesce(max(trade_id) FILTER (WHERE trade_time < {lo}), min(trade_id) - 1) "
            f"AS expected FROM {trades} WHERE trade_time >= {day_lo} AND trade_time < {hi} "
            f"GROUP BY symbol HAVING count_if(trade_time >= {lo}) > 0)",
            0.001,
        ),
        DqCheck(
            "invalid_trades",
            "silver.trades",
            "SELECT CAST(count_if(NOT (price > 0 AND qty > 0)) AS DOUBLE) AS observed, "
            "concat(count(*), ' rows') AS detail "
            f"FROM {trades} WHERE trade_time >= {lo} AND trade_time < {hi}",
            0,
        ),
        DqCheck(
            "invalid_quotes",
            "silver.quotes",
            "SELECT CAST(count_if(NOT (bid_px > 0 AND bid_px < ask_px)) AS DOUBLE) AS observed, "
            "concat(count(*), ' rows') AS detail "
            f"FROM {quotes} WHERE ingest_ts >= {lo} AND ingest_ts < {hi}",
            0,
        ),
        DqCheck(
            "volume_gold_vs_silver",
            "gold.ohlcv_1m",
            "SELECT CAST(coalesce(max(abs(coalesce(g.v, 0) - s.v)), 0) AS DOUBLE) AS observed, "
            "concat(count(*), ' symbols') AS detail "
            f"FROM (SELECT symbol, sum(qty) AS v FROM {trades} "
            f"WHERE trade_time >= {lo} AND trade_time < {hi} GROUP BY symbol) s "
            f"LEFT JOIN (SELECT symbol, sum(volume) AS v FROM {candles} "
            f"WHERE window_start >= {lo} AND window_start < {hi} GROUP BY symbol) g "
            "ON g.symbol = s.symbol",
            0,
        ),
        # Bronze keeps what could not be decoded (it also went to the DLQ topic).
        DqCheck(
            "undecodable_ratio",
            "bronze.trades_raw",
            "SELECT CAST(count_if(NOT decode_ok) / greatest(count(*), 1) AS DOUBLE) AS observed, "
            "concat(count(*), ' records') AS detail "
            f"FROM {bronze} WHERE kafka_ts >= {lo} AND kafka_ts < {hi}",
            0.001,
        ),
    ]


def run_checks(spark: SparkSession, checks: Sequence[DqCheck]) -> list[DqResult]:
    results = []
    for check in checks:
        try:
            row = spark.sql(check.sql).first()
        except Exception as exc:  # a broken check must not hide the others
            log.error("dq_check_error", check=check.name, error=str(exc)[:500])
            results.append(DqResult(check, None, f"error: {str(exc)[:200]}", error=True))
            continue
        observed = None if row is None or row["observed"] is None else float(row["observed"])
        detail = "no rows" if observed is None else str((row and row["detail"]) or "")
        results.append(DqResult(check, observed, detail))
    return results


def table(results: Sequence[DqResult]) -> str:
    lines = [f"{'status':<7}{'check':<30}{'observed':>14}{'threshold':>11}  detail"]
    for r in results:
        value = "-" if r.observed is None else f"{r.observed:,.4f}".rstrip("0").rstrip(".")
        lines.append(
            f"{'PASS' if r.ok else 'FAIL':<7}{r.check.name:<30}{value:>14}"
            f"{r.check.threshold:>11g}  {r.detail}"
        )
    passed = sum(1 for r in results if r.ok)
    lines.append(f"{passed}/{len(results)} checks passed")
    return "\n".join(lines)


def save(spark: SparkSession, target: str, run_at: datetime, results: Sequence[DqResult]) -> None:
    from csl.streaming.gold import local_frame  # noqa: PLC0415

    rows = [
        {
            "run_ts": run_at.astimezone(UTC).replace(tzinfo=None),
            "check_name": r.check.name,
            "table_name": r.check.table,
            "status": "pass" if r.ok else "fail",
            "observed": r.observed,
            "threshold": r.check.threshold,
            "detail": r.detail,
        }
        for r in results
    ]
    frame = local_frame(spark, rows, spark.table(target).schema.simpleString())
    frame.coalesce(1).writeTo(target).append()


def push(url: str, run_at: datetime, results: Sequence[DqResult]) -> None:
    registry = CollectorRegistry()
    ok = Gauge("dq_check_ok", "1 = passed, 0 = failed", ["check"], registry=registry)
    observed = Gauge("dq_check_observed", "Observed value", ["check"], registry=registry)
    limit = Gauge("dq_check_threshold", "Largest passing value", ["check"], registry=registry)
    ran = Gauge("dq_last_run_timestamp_seconds", "When the checks last ran", registry=registry)
    for r in results:
        ok.labels(r.check.name).set(1 if r.ok else 0)
        limit.labels(r.check.name).set(r.check.threshold)
        if r.observed is not None:
            observed.labels(r.check.name).set(r.observed)
    ran.set(run_at.timestamp())
    pushgateway.push(url, "csl_dq", registry)


def main(argv: list[str] | None = None) -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    argparse.ArgumentParser(description=__doc__.splitlines()[0]).parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    now = datetime.now(UTC)
    spark = build_session(settings, "csl-dq")
    try:
        results = run_checks(spark, build_checks(settings, now))
        save(spark, f"{settings.iceberg_catalog}.gold.dq_results", now, results)
    finally:
        spark.stop()
    push(settings.pushgateway_url, now, results)
    print(f"data quality {now:%Y-%m-%d %H:%M} UTC\n{table(results)}")
    return 0 if all(r.ok for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
