"""Write gold rows to ClickHouse serving tables (`md.<name>`), from the Spark driver.

Idempotency lives in the tables, not here: every target is a ReplacingMergeTree keyed by
(symbol, window_start) with `updated_at` as the version, so re-inserting a window (a retried
batch, a late-data recompute, a backfill) leaves one row per key after merges, and readers use
FINAL / argMax (ADR 0009). That is why a plain INSERT is enough and no read-before-write.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from csl.common.config import Settings
from csl.common.logging import get_logger

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

log = get_logger(__name__)

DATABASE = "md"


class ClickHouseSink:
    """Lazily connects on first insert, so the streaming app starts even if ClickHouse is
    still booting; a failed insert raises and fails the Spark batch, which is retried."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: Client | None = None

    def _connect(self) -> Client:
        import clickhouse_connect  # noqa: PLC0415 - only the Spark image installs it

        s = self._settings
        return clickhouse_connect.get_client(
            host=s.clickhouse_host,
            port=s.clickhouse_http_port,
            username=s.clickhouse_user,
            password=s.clickhouse_password,
            database=DATABASE,
            # gold_trades and gold_quotes insert from two threads through this one client. With a
            # session id ClickHouse rejects the second insert, and that stops the driver.
            autogenerate_session_id=False,
        )

    def insert_rows(self, table: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        if self._client is None:
            self._client = self._connect()
        columns = list(rows[0])
        self._client.insert(table, [[r[c] for c in columns] for r in rows], column_names=columns)
        log.debug("clickhouse_insert", table=table, rows=len(rows))
