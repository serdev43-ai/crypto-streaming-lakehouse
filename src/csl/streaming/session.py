"""SparkSession wired to the Lakekeeper REST catalog.

The catalog is registered as `lake` and made the default, so SQL and DDL say `bronze.trades_raw`
and work unchanged against the local Hadoop catalog the Spark tests use.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from csl.common.config import Settings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def catalog_conf(settings: Settings) -> dict[str, str]:
    """Iceberg REST catalog: Lakekeeper signs S3 requests (remote signing), so Spark itself
    holds no storage credentials; endpoint, region and path style come back per table."""
    prefix = f"spark.sql.catalog.{settings.iceberg_catalog}"
    return {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.type": "rest",
        f"{prefix}.uri": settings.iceberg_rest_uri,
        f"{prefix}.warehouse": settings.iceberg_warehouse,
        f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"{prefix}.header.X-Iceberg-Access-Delegation": "remote-signing",
        # Every streaming query runs in its own cloned session, and each clone caches table
        # metadata separately. With the cache on, gold recomputed windows from an old
        # silver.trades snapshot and lost trades (2026-12-22, ADR 0008).
        f"{prefix}.cache-enabled": "false",
        # DROP ... PURGE: Lakekeeper deletes the files. Spark cannot do it itself, because the
        # catalog no longer signs its requests once the table is dropped.
        f"{prefix}.rest-catalog-purge": "true",
    }


def spark_conf(settings: Settings, app_name: str) -> dict[str, str]:
    """Everything that must be set before the JVM starts, in one inspectable dict."""
    conf = {
        "spark.app.name": app_name,
        "spark.master": settings.spark_master,
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.driver.extraClassPath": f"{settings.spark_extra_jars}/*",
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        "spark.sql.defaultCatalog": settings.iceberg_catalog,
        "spark.sql.session.timeZone": "UTC",
        # 6 Kafka partitions; the default 200 shuffle partitions would mean 200 tiny tasks.
        "spark.sql.shuffle.partitions": "6",
        # Six queries share one driver; FAIR stops a slow MERGE from starving bronze.
        "spark.scheduler.mode": "FAIR",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.streaming.metricsEnabled": "true",
    }
    conf.update(catalog_conf(settings))
    return conf


def build_session(
    settings: Settings, app_name: str, overrides: dict[str, str] | None = None
) -> SparkSession:
    from pyspark.sql import SparkSession  # noqa: PLC0415 - keep pyspark off the import path

    builder = SparkSession.builder
    for key, value in {**spark_conf(settings, app_name), **(overrides or {})}.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
