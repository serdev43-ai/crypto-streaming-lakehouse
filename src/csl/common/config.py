"""Typed settings read from the environment (and `.env` for local runs).

Every service reads the same `Settings` class so that a variable has one name, one default and
one validation rule everywhere. Defaults point at the local compose stack; nothing here is a
secret except the dev-only S3 credentials, which are documented as such in `.env.example`.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

DEFAULT_SYMBOLS = (
    "btcusdt,ethusdt,bnbusdt,solusdt,xrpusdt,dogeusdt,adausdt,avaxusdt,"
    "linkusdt,dotusdt,trxusdt,ltcusdt,nearusdt,atomusdt,uniusdt"
)


class Settings(BaseSettings):
    """Runtime configuration shared by the producer, Spark jobs and batch tools."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # --- Source (Binance public market data, no key) ---
    # NoDecode: the env var is a plain comma-separated list, not JSON.
    symbols: Annotated[tuple[str, ...], NoDecode] = Field(default=tuple(DEFAULT_SYMBOLS.split(",")))
    ws_base_url: str = "wss://data-stream.binance.vision"
    rest_base_url: str = "https://data-api.binance.vision"
    dumps_base_url: str = "https://data.binance.vision"

    # --- Kafka / Schema Registry (Redpanda) ---
    kafka_bootstrap: str = "localhost:19092"
    schema_registry_url: str = "http://localhost:8081"
    topic_trades: str = "md.trades.v1"
    topic_quotes: str = "md.quotes.v1"
    topic_dlq: str = "md.dlq.v1"
    topic_trades_backfill: str = "md.trades.backfill.v1"
    # Prod mode: schemas are registered by ops/CI (`make schemas-register`), never by the producer.
    schema_auto_register: bool = False

    # --- Producer ---
    producer_id: str = ""  # empty → "<hostname>-<pid>"
    producer_source: str = Field(default="ws", pattern="^(ws|replay)$")
    replay_file: str = "tests/fixtures/ws_sample.jsonl"
    replay_speed: float = Field(default=1.0, ge=0)  # 0 = as fast as possible
    streams: Annotated[tuple[str, ...], NoDecode] = ("trade", "bookTicker")
    max_streams_per_connection: int = Field(default=1024, ge=1)
    ws_read_timeout_s: float = Field(default=30.0, gt=0)
    ws_open_timeout_s: float = Field(default=15.0, gt=0)
    ws_rotate_after_s: float = Field(default=23 * 3600 + 50 * 60, gt=0)
    backoff_base_s: float = Field(default=1.0, gt=0)
    backoff_cap_s: float = Field(default=60.0, gt=0)
    backoff_reset_after_s: float = Field(default=60.0, gt=0)
    queue_max: int = Field(default=10_000, ge=1)
    gap_grace_s: float = Field(default=5.0, ge=0)
    gaps_file: str = "data/gaps/gaps.jsonl"
    metrics_port: int = 8000
    health_max_message_age_s: float = Field(default=60.0, gt=0)
    kafka_linger_ms: int = Field(default=20, ge=0)
    kafka_compression: str = "zstd"

    # --- Object storage + Iceberg catalog ---
    s3_endpoint: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_region: str = "us-east-1"
    iceberg_rest_uri: str = "http://localhost:8181"
    iceberg_warehouse: str = "s3://warehouse/"

    # --- ClickHouse ---
    clickhouse_host: str = "localhost"
    clickhouse_http_port: int = 8123
    clickhouse_user: str = "default"
    clickhouse_password: str = ""

    # --- Ops ---
    log_level: str = "INFO"
    log_json: bool = True

    @field_validator("symbols", mode="before")
    @classmethod
    def _split_symbols(cls, value: object) -> object:
        """Accept `btcusdt,ETHUSDT` from env; Binance stream names are lower-case."""
        if isinstance(value, str):
            value = value.split(",")
        if isinstance(value, list | tuple):
            cleaned = tuple(str(v).strip().lower() for v in value if str(v).strip())
            if not cleaned:
                raise ValueError("SYMBOLS must name at least one symbol")
            if len(set(cleaned)) != len(cleaned):
                raise ValueError("SYMBOLS contains duplicates")
            return cleaned
        return value

    @field_validator("streams", mode="before")
    @classmethod
    def _split_streams(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(v.strip() for v in value.split(",") if v.strip())
        return value

    @field_validator("log_level")
    @classmethod
    def _upper_level(cls, value: str) -> str:
        return value.upper()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """One Settings instance per process; tests construct `Settings(...)` directly."""
    return Settings()
