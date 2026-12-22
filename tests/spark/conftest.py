"""Local SparkSession for Spark tests: same session builder as production, but the `lake`
catalog is an Iceberg Hadoop catalog in a temp dir instead of Lakekeeper + Garage."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from pyspark.sql import DataFrame, SparkSession

from csl.common.config import Settings
from csl.common.schemas import load
from csl.streaming import ddl
from csl.streaming.session import build_session


@pytest.fixture(scope="session")
def settings(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        spark_master="local[2]",
        spark_driver_memory="768m",  # like the batch jobs: the tests run next to the live stack
        spark_checkpoint_dir=str(tmp_path_factory.mktemp("checkpoints")),
        # The recorded fixture is from 2026-12-18; keep it valid however old it gets.
        dq_max_trade_age_s=100 * 365 * 24 * 3600,
    )


@pytest.fixture(scope="session")
def spark(settings: Settings, tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("warehouse")
    session = build_session(
        settings,
        "csl-spark-tests",
        {
            "spark.sql.catalog.lake.type": "hadoop",
            "spark.sql.catalog.lake.warehouse": f"file://{warehouse}",
            "spark.sql.catalog.lake.io-impl": "org.apache.iceberg.hadoop.HadoopFileIO",
            "spark.sql.catalog.lake.rest-catalog-purge": "false",  # REST catalogs only
            "spark.ui.enabled": "false",
            "spark.sql.shuffle.partitions": "2",
        },
    )
    yield session
    session.stop()


@pytest.fixture
def tables(spark: SparkSession) -> SparkSession:
    """Fresh, empty tables for each test."""
    for ns in ("bronze", "silver", "gold"):
        if spark.sql(f"SHOW NAMESPACES LIKE '{ns}'").count():
            for row in spark.sql(f"SHOW TABLES IN {ns}").collect():
                spark.sql(f"DROP TABLE {ns}.{row.tableName} PURGE")
    ddl.apply(spark)
    return spark


class Framer:
    """Confluent-framed Avro values, produced by the same serializer the producer uses."""

    def __init__(self) -> None:
        self.registry = SchemaRegistryClient.new_client({"url": "mock://spark-tests"})
        self.ids: dict[str, int] = {}
        self._ser: dict[str, AvroSerializer] = {}

    def schemas(self, name: str) -> dict[int, str]:
        self._serializer(name)
        return {self.ids[name]: load(name).text}

    def _serializer(self, name: str) -> AvroSerializer:
        if name not in self._ser:
            subject = f"t.{name}-value"
            self.ids[name] = self.registry.register_schema(subject, Schema(load(name).text, "AVRO"))
            self._ser[name] = AvroSerializer(
                self.registry, load(name).text, conf={"auto.register.schemas": False}
            )
        return self._ser[name]

    def frame(self, name: str, record: dict[str, Any]) -> bytes:
        ctx = SerializationContext(f"t.{name}", MessageField.VALUE)
        out = self._serializer(name)(record, ctx)
        assert out is not None
        return out


@pytest.fixture(scope="session")
def framer() -> Framer:
    return Framer()


def kafka_rows(
    spark: SparkSession, topic: str, values: list[bytes | None], first_offset: int = 0
) -> DataFrame:
    """Rows shaped like the Kafka source: topic, partition, offset, timestamp, key, value."""
    ts = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    rows = [
        (topic, 0, first_offset + i, ts, b"BTCUSDT", bytearray(v) if v is not None else None)
        for i, v in enumerate(values)
    ]
    return spark.createDataFrame(
        rows,
        "topic string, partition int, offset long, timestamp timestamp, key binary, value binary",
    )


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
