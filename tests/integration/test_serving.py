"""Running stack (`make up`): ClickHouse consumes Kafka itself and receives gold from Spark.

Only what the host can see over HTTP. Equality with Iceberg gold needs Spark and is checked
by `make verify-serving`.
"""

from __future__ import annotations

import socket
import time

import httpx
import pytest

from csl.common.config import get_settings
from csl.quality.verify_serving import KAFKA_ERRORS

pytestmark = pytest.mark.integration


def _query(sql: str) -> list[list[str]]:
    s = get_settings()
    resp = httpx.post(
        f"http://{s.clickhouse_host}:{s.clickhouse_http_port}/",
        content=sql,
        headers={
            "X-ClickHouse-User": s.clickhouse_user,
            "X-ClickHouse-Key": s.clickhouse_password,
        },
        timeout=30,
    )
    assert resp.status_code == 200, resp.text
    return [line.split("\t") for line in resp.text.splitlines()]


@pytest.fixture(scope="module", autouse=True)
def _stack_up() -> None:
    s = get_settings()
    with socket.socket() as sock:
        sock.settimeout(1)
        if sock.connect_ex((s.clickhouse_host, s.clickhouse_http_port)) != 0:
            pytest.skip("ClickHouse not running (make up)")


def test_every_kafka_message_was_parsed() -> None:
    assert _query(KAFKA_ERRORS)[0][0] == "0"


def test_trades_and_quotes_keep_arriving_for_every_symbol() -> None:
    sql = "SELECT count() FROM md.{} WHERE ch_inserted_at >= now() - INTERVAL 10 MINUTE"
    first = {t: int(_query(sql.format(t))[0][0]) for t in ("trades", "quotes")}
    deadline = time.monotonic() + 30
    newest = "SELECT max(ch_inserted_at) FROM md.{}"
    before = {t: _query(newest.format(t))[0][0] for t in first}
    while time.monotonic() < deadline:
        time.sleep(3)
        after = {t: _query(newest.format(t))[0][0] for t in first}
        if all(after[t] > before[t] for t in first):
            break
    assert all(after[t] > before[t] for t in first), (before, after)
    assert all(n > 0 for n in first.values())
    symbols = {r[0] for r in _query("SELECT symbol FROM md.quotes_latest FINAL")}
    assert symbols == {s.upper() for s in get_settings().symbols}


def test_gold_copies_have_one_row_per_window_with_final() -> None:
    for table in ("ohlcv_1m", "ohlcv_5m", "spread_1m", "anomalies_1m"):
        total, unique = _query(
            f"SELECT count(), uniqExact(symbol, window_start) FROM md.{table} FINAL"
        )[0]
        assert int(total) > 0, table
        assert total == unique, table


def test_live_view_shows_the_current_minutes() -> None:
    ((rows, broken),) = _query(
        "SELECT count(), countIf(low > open OR low > close OR high < open OR high < close) "
        "FROM md.ohlcv_1m_live WHERE window_start >= now() - INTERVAL 5 MINUTE"
    )
    assert int(rows) > 0 and broken == "0"
