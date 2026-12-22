"""Running stack (`make up`): the Spark job keeps committing bronze and silver snapshots.

Reads table metadata from the Lakekeeper REST catalog (host port 8181), not the data files.
The files live behind `http://garage:3900`, which the host cannot resolve. Duplicate checks
need Spark and run with `make sql` (see docs/evidence/spark_live_*.txt).
"""

from __future__ import annotations

import socket
import time

import httpx
import pytest

pytestmark = pytest.mark.integration

CATALOG = "http://localhost:8181/catalog"
WAREHOUSE = "lakehouse"
METRICS = "http://localhost:8001/metrics"
# Silver first: silver is built from bronze, so reading bronze second can only make it newer.
TABLES = (
    "silver.trades",
    "silver.quotes",
    "bronze.trades_raw",
    "bronze.trades_dump",
    "bronze.quotes_raw",
)


def _reachable(host: str, port: int) -> bool:
    with socket.socket() as sock:
        sock.settimeout(1)
        return sock.connect_ex((host, port)) == 0


@pytest.fixture(scope="module", autouse=True)
def _stack_up() -> None:
    if not (_reachable("localhost", 8181) and _reachable("localhost", 8001)):
        pytest.skip("lakehouse stack not running (make up)")


def _prefix(client: httpx.Client) -> str:
    """Lakekeeper puts the warehouse id in the URL; /v1/config returns it as `prefix`.

    The REST spec lets a server send it in `defaults` or `overrides` (overrides win);
    Lakekeeper 0.15.3 sends it in `defaults`."""
    resp = client.get(f"{CATALOG}/v1/config", params={"warehouse": WAREHOUSE})
    resp.raise_for_status()
    config = resp.json()
    return str({**config.get("defaults", {}), **config.get("overrides", {})}["prefix"])


def _total_records(client: httpx.Client, prefix: str, table: str) -> int:
    namespace, name = table.split(".")
    resp = client.get(f"{CATALOG}/v1/{prefix}/namespaces/{namespace}/tables/{name}")
    resp.raise_for_status()
    metadata = resp.json()["metadata"]
    current = metadata.get("current-snapshot-id")
    if current is None or current == -1:
        return 0
    (snapshot,) = [s for s in metadata["snapshots"] if s["snapshot-id"] == current]
    return int(snapshot["summary"]["total-records"])


def _counts() -> dict[str, int]:
    with httpx.Client(timeout=10) as client:
        prefix = _prefix(client)
        return {t: _total_records(client, prefix, t) for t in TABLES}


def test_bronze_and_silver_grow_and_bronze_is_never_behind() -> None:
    first = later = _counts()
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        time.sleep(15)
        later = _counts()
        if later["silver.trades"] > first["silver.trades"]:
            break
    assert later["bronze.trades_raw"] > first["bronze.trades_raw"]
    assert later["silver.trades"] > first["silver.trades"]
    assert later["silver.quotes"] > first["silver.quotes"]
    # Silver is built from bronze, so it never holds more rows (decode failures and DQ rejects
    # only make it smaller). TABLES reads silver first, so bronze is never the older snapshot.
    # Trades have a second bronze table, the daily dumps loaded by `make backfill`.
    bronze_trades = later["bronze.trades_raw"] + later["bronze.trades_dump"]
    assert later["silver.trades"] <= bronze_trades
    assert later["silver.quotes"] <= later["bronze.quotes_raw"]


def test_streaming_metrics_report_six_active_queries() -> None:
    body = httpx.get(METRICS, timeout=5).text
    active = [
        line
        for line in body.splitlines()
        if line.startswith("spark_query_active{") and line.endswith(" 1.0")
    ]
    assert len(active) == 6, active
    assert 'silver_rows_total{outcome="valid",table="lake.silver.trades"}' in body
