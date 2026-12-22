"""Show that data moves through every layer: count two minutes of live traffic per stage.

The numbers come from the metrics each stage exports, not from the tables: counting in Iceberg
would start a second Spark JVM, for which this laptop has little memory. The layers are read a
few milliseconds apart and Spark works in 10 s batches, so they differ by a batch or so.

CLI: make demo
"""

from __future__ import annotations

import argparse
import re
import sys
import time
import urllib.parse
import urllib.request

from csl.common.config import Settings, get_settings

URLS = {
    "Grafana (dashboards)": "http://localhost:3001",
    "Prometheus (targets, alerts)": "http://localhost:9090/alerts",
    "Redpanda Console (topics)": "http://localhost:8090",
    "Spark UI": "http://localhost:4040",
}
PRODUCER, SPARK = "http://localhost:8000/metrics", "http://localhost:8001/metrics"
SERIES = re.compile(r"^(\w+)(?:\{(.*)\})? (\S+)$")


def total(text: str, name: str, **labels: str) -> float:
    """Sum of the series of one metric that carry these labels."""
    wanted = [f'{k}="{v}"' for k, v in labels.items()]
    result = 0.0
    for line in text.splitlines():
        match = SERIES.match(line)
        if match and match[1] == name and all(w in (match[2] or "") for w in wanted):
            result += float(match[3])
    return result


def get(url: str) -> str:
    with urllib.request.urlopen(url, timeout=10) as response:
        return str(response.read().decode())


def clickhouse_rows(settings: Settings, table: str, since: float) -> float:
    """Rows inserted after `since`. Not count(): merges drop duplicates and expired rows, so the
    size of a table can shrink while data arrives."""
    sql = f"SELECT count() FROM md.{table} WHERE ch_inserted_at >= toDateTime64({since:.3f}, 3)"
    host = f"http://{settings.clickhouse_host}:{settings.clickhouse_http_port}"
    request = urllib.request.Request(
        f"{host}/?{urllib.parse.urlencode({'query': sql})}",
        headers={
            "X-ClickHouse-User": settings.clickhouse_user,
            "X-ClickHouse-Key": settings.clickhouse_password,
        },
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return float(response.read())


def snapshot(settings: Settings, started: float) -> dict[str, tuple[float, float]]:
    """(trades, quotes) seen so far by each stage."""
    producer, spark = get(PRODUCER), get(SPARK)
    return {
        "producer -> Kafka": (
            total(producer, "producer_messages_sent_total", topic="md.trades.v1"),
            total(producer, "producer_messages_sent_total", topic="md.quotes.v1"),
        ),
        "bronze (Iceberg)": (
            total(spark, "spark_query_input_rows_total", query="bronze_trades"),
            total(spark, "spark_query_input_rows_total", query="bronze_quotes"),
        ),
        "silver (Iceberg)": (
            total(spark, "silver_rows_total", table="lake.silver.trades", outcome="valid"),
            total(spark, "silver_rows_total", table="lake.silver.quotes", outcome="valid"),
        ),
        "gold, windows written": (
            total(spark, "gold_windows_written_total", query="gold_trades"),
            total(spark, "gold_windows_written_total", query="gold_quotes"),
        ),
        "ClickHouse": (
            clickhouse_rows(settings, "trades", started),
            clickhouse_rows(settings, "quotes", started),
        ),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seconds", type=int, default=120)
    args = parser.parse_args()
    settings, started = get_settings(), time.time()
    print("\nOpen:")
    for name, url in URLS.items():
        print(f"  {name:<30}{url}")
    print(f"\nCounting live traffic for {args.seconds} s ...", flush=True)
    before = snapshot(settings, started)
    time.sleep(args.seconds)
    after = snapshot(settings, started)
    print(f"\n{'stage':<24}{'trades':>10}{'quotes':>10}")
    silent = []
    for stage, (trades, quotes) in after.items():
        delta = (trades - before[stage][0], quotes - before[stage][1])
        print(f"{stage:<24}{delta[0]:>10,.0f}{delta[1]:>10,.0f}")
        if min(delta) <= 0:
            silent.append(stage)
    if silent:
        print(f"\nFAIL: nothing arrived in: {', '.join(silent)}")
        return 1
    print("\nOK: every stage received trades and quotes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
