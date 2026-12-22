"""Streaming pieces that need no JVM: Spark config, DDL parsing, progress → metrics."""

from __future__ import annotations

from prometheus_client import REGISTRY

from csl.common.config import Settings
from csl.common.schemas import load
from csl.streaming import ddl, metrics
from csl.streaming.avro import required_field
from csl.streaming.session import spark_conf


def test_spark_conf_points_at_rest_catalog_with_remote_signing() -> None:
    settings = Settings(_env_file=None, iceberg_rest_uri="http://lk:8181/catalog")  # type: ignore[call-arg]
    conf = spark_conf(settings, "t")
    assert conf["spark.sql.catalog.lake"] == "org.apache.iceberg.spark.SparkCatalog"
    assert conf["spark.sql.catalog.lake.uri"] == "http://lk:8181/catalog"
    assert conf["spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation"] == "remote-signing"
    assert conf["spark.sql.defaultCatalog"] == "lake"
    assert conf["spark.sql.session.timeZone"] == "UTC"
    assert conf["spark.driver.extraClassPath"] == "/opt/spark-jars/*"
    # No storage credentials in Spark: Lakekeeper signs requests.
    assert not any("secret" in k or "access-key" in k for k in conf)


def test_split_statements_ignores_comments() -> None:
    text = "-- header; with a semicolon\nCREATE A;\n\n-- x\nCREATE B (\n  c INT\n);\n"
    assert ddl.split_statements(text) == ["CREATE A", "CREATE B (\n  c INT\n)"]


def test_repo_ddl_creates_every_table_idempotently() -> None:
    stmts = ddl.statements()
    tables = [s.split()[5] for s in stmts if s.startswith("CREATE TABLE")]
    assert tables == [
        "bronze.trades_raw",
        "bronze.quotes_raw",
        "silver.trades",
        "silver.trades_rejected",
        "silver.quotes",
        "silver.quotes_rejected",
        "gold.ohlcv_1m",
        "gold.ohlcv_5m",
        "gold.spread_1m",
        "gold.anomalies_1m",
        "bronze.trades_dump",
        "bronze._backfill_manifest",
        "gold.reconciliation_daily",
        "gold.dq_results",
    ]
    creates = [s for s in stmts if s.startswith("CREATE")]
    assert all("IF NOT EXISTS" in s for s in creates)


def _value(name: str, **labels: str) -> float:
    value = REGISTRY.get_sample_value(name, labels)
    return 0.0 if value is None else value


def test_record_progress_updates_metrics() -> None:
    before = _value("spark_query_input_rows_total", query="q_test")
    metrics.record_progress(
        {
            "name": "q_test",
            "timestamp": "2026-12-18T12:00:00.000Z",
            "numInputRows": 120,
            "inputRowsPerSecond": 12.0,
            "processedRowsPerSecond": 60.0,
            "batchDuration": 2000,
            "sources": [
                {"endOffset": {"md.t": {"0": 120, "3": 7}}},
                {"endOffset": {"version": 1, "snapshot_id": 5, "position": 0}},  # Iceberg source
            ],
        }
    )
    assert _value("spark_query_input_rows_total", query="q_test") - before == 120
    assert _value("spark_query_processed_rows_per_second", query="q_test") == 60.0
    offsets = {
        (s.labels["topic"], s.labels["partition"]): s.value
        for m in REGISTRY.collect()
        if m.name == "spark_query_kafka_next_offset"
        for s in m.samples
    }
    assert offsets == {("md.t", "0"): 120, ("md.t", "3"): 7}
    assert _value("spark_query_last_progress_timestamp_seconds", query="q_test") == 1797595202.0


def test_record_progress_tolerates_sparse_progress() -> None:
    metrics.record_progress({"name": "q_sparse", "numInputRows": 0, "durationMs": {}})
    assert _value("spark_query_batches_total", query="q_sparse") == 1


def test_an_idle_query_counts_as_alive() -> None:
    metrics.record_idle("q_idle", "2026-12-18T12:00:00.000Z")
    assert _value("spark_query_last_progress_timestamp_seconds", query="q_idle") == 1797595200.0


def test_record_silver_counts_outcomes() -> None:
    metrics.record_silver("t_test", {"valid": 5, "rejected": 1, "dlq": 0})
    assert _value("silver_rows_total", table="t_test", outcome="valid") == 5
    assert _value("silver_rows_total", table="t_test", outcome="rejected") == 1


def test_required_field_is_a_non_nullable_key_field() -> None:
    """Corrupt-record detection relies on this field never being NULL in a decoded record."""
    assert required_field(load("trade").text) == "symbol"
    assert required_field(load("quote").text) == "symbol"
