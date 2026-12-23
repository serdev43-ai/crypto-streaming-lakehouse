"""Failure drills: break one thing on purpose, watch the alerts, prove that nothing was lost.

    make drill-kill-spark | drill-broker-restart | drill-store-down | drill-ws-chaos
    make drill-poison-pill | drill-schema-break

Every drill writes docs/evidence/drill_<name>_<date>.md with the commands, their real output and
the alert times. The proof is SQL over the minutes around the failure (csl.quality.drill_proof);
it runs in the batch container under the lock of the scheduled jobs, because the Docker VM has
memory for only one Spark JVM next to the stream. Needs `make up-batch`.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from csl.common.config import get_settings
from csl.common.schemas import COMPATIBILITY, load
from csl.producer.messages import TradeEvent, parse_frame
from csl.producer.router import trade_record
from csl.quality.verify_serving import DRILL_MARK

ROOT = Path(__file__).resolve().parents[1]
PROMETHEUS = "http://localhost:9090"
SPARK_UI = "http://localhost:4040/api/v1/applications"
SPARK_METRICS = "http://localhost:8001/metrics"
SPARK, PRODUCER = "csl-spark-streaming-1", "csl-producer-1"
BROKER, STORE, BATCH = "csl-redpanda-1", "csl-garage-1", "csl-batch-1"
NETWORK = "csl_default"
# Drops Spark's start-up chatter, keeps real errors and the exit code.
ERRORS_ONLY = (
    " 2>&1 | grep -vE ' WARN |^WARNING|^Using Spark|^Setting def|^To adjust'; exit ${PIPESTATUS[0]}"
)
NEEDED_BYTES = 1.6 * 2**30
SPARK_STATE = "docker inspect -f 'restarts={{.RestartCount}} started={{.State.StartedAt}}' " + SPARK
MISSING_TRADES = (
    "curl -s localhost:8000/metrics | grep '^producer_missing_trades_total' "
    "| awk '{s+=$2} END {print s+0, \"missing trades\"}'"
)
COMPOSE = "docker compose --project-directory . -f compose/docker-compose.yml -p csl --profile lite"


class Drill:
    """Runs commands and keeps a transcript; a thread notes when alerts change state."""

    def __init__(self, name: str, title: str) -> None:
        self.settings = get_settings()
        self.started = datetime.now(UTC)
        self.path = ROOT / f"docs/evidence/drill_{name}_{self.started:%Y-%m-%d}.md"
        self.lines = [f"# Drill: {title}", ""]
        self.alerts: list[str] = []
        self._watching = True
        self._polled = False
        self._thread = threading.Thread(target=self._watch_alerts, daemon=True)
        self._thread.start()

    def note(self, text: str) -> None:
        line = f"{datetime.now(UTC):%H:%M:%S} UTC · {text}"
        print(line, flush=True)
        self.lines += [line, ""]

    def block(self, text: str) -> None:
        print(text, flush=True)
        self.lines += ["```", text.rstrip(), "```", ""]

    def sh(self, command: str, *, quiet: bool = False, limit: int = 40) -> str:
        done = subprocess.run(
            ["bash", "-c", command], cwd=ROOT, capture_output=True, text=True, check=False
        )
        out = (done.stdout + done.stderr).strip()
        if not quiet:
            shown = "\n".join(out.splitlines()[-limit:])
            code = f"\n[exit {done.returncode}]" if done.returncode else ""
            self.block(f"$ {command}\n{shown}{code}")
        return out

    def _firing(self) -> dict[str, str]:
        data = httpx.get(f"{PROMETHEUS}/api/v1/alerts", timeout=5).json()["data"]["alerts"]
        found = {}
        for alert in data:
            labels = alert["labels"]
            extra = [labels[k] for k in ("query", "consumer", "check", "symbol") if k in labels]
            found[" ".join([labels["alertname"], *extra])] = alert["state"]
        return found

    def _watch_alerts(self) -> None:
        before: dict[str, str] = {}
        while self._watching:
            try:
                now = self._firing()
            except (httpx.HTTPError, ValueError):
                now = before
            stamp = f"{datetime.now(UTC):%H:%M:%S}"
            for name in sorted(now.keys() | before.keys()):
                if now.get(name) != before.get(name):
                    since = "" if self._polled else " (already before the drill)"
                    self.alerts.append(f"{stamp}  {name}: {now.get(name, 'resolved')}{since}")
            before = now
            self._polled = True
            time.sleep(5)

    def finish(self, ok: bool) -> int:
        self._watching = False
        self._thread.join(timeout=10)
        self.lines += ["## Alerts during the drill", ""]
        self.block("\n".join(self.alerts) or "none")
        self.lines += ["## Result", "", "PASSED" if ok else "FAILED", ""]
        text = "\n".join(self.lines)
        self.path.write_text("\n".join(line.rstrip() for line in text.splitlines()) + "\n")
        print(f"{'PASSED' if ok else 'FAILED'} -> {self.path.relative_to(ROOT)}")
        return 0 if ok else 1


def metric(name: str, label: str) -> float | None:
    try:
        text = httpx.get(SPARK_METRICS, timeout=5).text
    except httpx.HTTPError:
        return None
    for line in text.splitlines():
        if line.startswith(f"{name}{{") and label in line:
            return float(line.rsplit(" ", 1)[1])
    return None


def clickhouse(drill: Drill, sql: str) -> str:
    s = drill.settings
    response = httpx.post(
        f"http://{s.clickhouse_host}:{s.clickhouse_http_port}/",
        content=sql,
        headers={"X-ClickHouse-User": s.clickhouse_user, "X-ClickHouse-Key": s.clickhouse_password},
        timeout=60,
    )
    if response.status_code != httpx.codes.OK:
        raise RuntimeError(response.text)
    return response.text.strip()


def enough_memory() -> bool:
    """The proof starts a second Spark JVM (about 1.5 GiB). Without room for it the kernel kills
    something, and the drill would show that instead of the failure it is about."""
    query = {"query": "docker_vm_memory_available_bytes"}
    try:
        answer = httpx.get(f"{PROMETHEUS}/api/v1/query", params=query, timeout=5).json()
    except httpx.HTTPError as exc:  # it answers late exactly when the VM has no memory left
        print(f"Prometheus does not answer: {type(exc).__name__}", flush=True)
        return False
    result = answer["data"]["result"]
    free = float(result[0]["value"][1]) if result else 0.0
    print(
        f"{free / 2**30:.1f} GiB free in the Docker VM, needed {NEEDED_BYTES / 2**30:.1f}",
        flush=True,
    )
    return free >= NEEDED_BYTES


def minute(at: datetime) -> datetime:
    return at.replace(second=0, microsecond=0)


def wait_until(what: str, ready: Callable[[], bool], timeout_s: float, every_s: float = 5) -> bool:
    end = time.monotonic() + timeout_s
    while time.monotonic() < end:
        try:
            if ready():
                return True
        except httpx.HTTPError as exc:  # a service that is still coming back is "not ready"
            print(f"{what}: {type(exc).__name__}", flush=True)
        time.sleep(every_s)
    print(f"timeout: {what}", flush=True)
    return False


def recover_and_prove(drill: Drill, broken_at: datetime) -> bool:
    """Wait until gold has passed the minute after now, then check the range by SQL."""
    lo, hi = (
        minute(broken_at) - timedelta(minutes=3),
        minute(datetime.now(UTC)) + timedelta(minutes=2),
    )
    drill.note(f"Waiting until gold is final up to {hi:%H:%M}")

    def ready() -> bool:
        gold = metric("gold_watermark_timestamp_seconds", 'query="gold_trades"')
        newest = clickhouse(drill, "SELECT toUnixTimestamp(max(trade_time)) FROM md.trades")
        return gold is not None and gold >= hi.timestamp() and int(newest) >= hi.timestamp()

    if not wait_until("gold did not catch up", ready, timeout_s=900):
        drill.note("Gold did not catch up within 15 minutes")
        return False
    time.sleep(30)  # one more trigger: the last windows are written and visible
    return prove(drill, lo, hi)


def prove(drill: Drill, lo: datetime, hi: datetime, attempts: int = 3) -> bool:
    """Run the SQL proof. It only reads, so it may be repeated when its JVM was killed, which
    happens when another project takes the memory. A check that says FAIL is never repeated."""
    for attempt in range(1, attempts + 1):
        wait_until("no free memory for the proof", enough_memory, timeout_s=600, every_s=10)
        drill.note(f"Proof, attempt {attempt}:")
        out = drill.sh(
            f"docker exec {BATCH} flock /tmp/csl-batch.lock python -m csl.quality.drill_proof"
            f" --from {lo:%Y-%m-%dT%H:%M} --to {hi:%Y-%m-%dT%H:%M}" + ERRORS_ONLY,
            limit=12,
        )
        if "checks passed" in out or "FAIL" in out:
            return "FAIL" not in out
        drill.note("No verdict: the JVM of the proof died")
    return False


def checkpoint_state(drill: Drill) -> None:
    drill.note("Newest planned and newest finished batch in the checkpoints")
    drill.sh(
        f"docker exec {BATCH} sh -c 'cd /data/checkpoints; for q in *; do "
        'echo "$q planned=$(ls $q/offsets | sort -n | tail -1) '
        "finished=$(ls $q/commits | sort -n | tail -1)\"; done'"
    )


def kill_spark(drill: Drill) -> bool:
    down_s = 150
    app = httpx.get(SPARK_UI, timeout=5).json()[0]["id"]
    drill.note("Waiting for a running silver_trades batch (Spark UI REST API)")
    batch = ""
    while not batch:
        for job in httpx.get(f"{SPARK_UI}/{app}/jobs?status=running", timeout=5).json():
            text = job.get("description") or ""
            if text.startswith("silver_trades"):
                batch = text.splitlines()[-1]
        time.sleep(0.02)
    broken_at = datetime.now(UTC)
    drill.sh(f"docker kill --signal KILL {SPARK}")
    drill.note(f"Killed while silver_trades was running {batch}")
    checkpoint_state(drill)
    drill.note(f"Leaving Spark down for {down_s} s; the producer keeps writing to Kafka")
    time.sleep(down_s)
    drill.sh(f"docker start {SPARK}")
    return recover_and_prove(drill, broken_at)


def broker_restart(drill: Drill) -> bool:
    broken_at = datetime.now(UTC)
    drill.sh(f"time docker restart {BROKER}")
    wait_until(
        "broker is not healthy",
        lambda: (
            drill.sh(f"docker inspect -f '{{{{.State.Health.Status}}}}' {BROKER}", quiet=True)
            == "healthy"
        ),
        timeout_s=120,
        every_s=1,
    )
    drill.note("Broker is healthy again")
    ok = recover_and_prove(drill, broken_at)
    since = f"{broken_at:%Y-%m-%dT%H:%M:%SZ}"
    drill.note("Producer: undelivered messages, queue, errors")
    drill.sh(
        "curl -s localhost:8000/metrics | grep -E "
        "'^(producer_send_errors_total|producer_ws_connected|producer_queue_full_wait)'"
    )
    drill.note("Spark: did the driver stop?")
    drill.sh(SPARK_STATE)
    drill.sh(
        f"docker logs {SPARK} --since {since} 2>&1 | grep -cE 'Disconnected|disconnected' || true"
    )
    return ok


def store_down(drill: Drill) -> bool:
    drill.sh(SPARK_STATE)
    broken_at = datetime.now(UTC)
    # The scheduled jobs wait for this lock: a failed job would only be noise here.
    drill.sh(f"docker exec -d {BATCH} flock /tmp/csl-batch.lock sleep 90", quiet=True)
    drill.sh(f"docker stop {STORE}")
    time.sleep(60)
    drill.sh(f"docker start {STORE}")
    drill.note("Storage is back")
    ok = recover_and_prove(drill, broken_at)
    drill.note("Did the driver survive, or did Docker restart it?")
    drill.sh(SPARK_STATE)
    since = f"{broken_at:%Y-%m-%dT%H:%M:%SZ}"
    drill.sh(
        f"docker logs {SPARK} --since {since} 2>&1 | grep -E "
        '\'"event": "(query_failed|queries_started|stopped|torn_batch)\' '
        r"""| sed -E 's/"error": .*"event"/"error": "...", "event"/'"""
    )
    return ok


def ws_chaos(drill: Drill, seconds: int = 30) -> bool:
    drill.sh(MISSING_TRADES)
    broken_at = datetime.now(UTC)
    drill.sh(f"docker network disconnect {NETWORK} {PRODUCER}")
    drill.note(f"The producer has no network for {seconds} s: neither Binance nor Kafka")
    time.sleep(seconds)
    drill.sh(f"docker network connect --alias producer {NETWORK} {PRODUCER}")
    ok = recover_and_prove(drill, broken_at)
    since = f"{broken_at:%Y-%m-%dT%H:%M:%SZ}"
    drill.note("What the producer did")
    drill.sh(
        f'docker logs {PRODUCER} --since {since} 2>&1 | grep -E \'"event": "ws_\' | cut -c1-230',
        limit=14,
    )
    drill.sh(MISSING_TRADES)
    return ok


def poison_pill(drill: Drill) -> bool:
    topic = drill.settings.topic_trades
    schema_id = httpx.get(
        f"{drill.settings.schema_registry_url}/subjects/{topic}-value/versions/latest", timeout=5
    ).json()["id"]
    mark = DRILL_MARK.encode()
    pills = {
        "no magic byte": mark + b": plain text",
        "unknown schema id": b"\0" + (999_999).to_bytes(4, "big") + mark + b": unknown schema",
        "valid header, broken body": b"\0" + schema_id.to_bytes(4, "big") + mark + b": broken body",
    }
    sent: list[str] = []

    def delivered(err: Any, msg: Any) -> None:
        sent.append(f"{msg.topic()}/{msg.partition()}@{msg.offset()} {msg.value()!r} error={err}")

    broken_at = datetime.now(UTC)
    producer = Producer({"bootstrap.servers": drill.settings.kafka_bootstrap})
    for value in pills.values():
        producer.produce(topic, key=mark, value=value, on_delivery=delivered)
    producer.flush(10)
    drill.note(f"Three bad messages sent to the live topic: {', '.join(pills)}")
    drill.block("\n".join(sent))
    wait_until(
        "DLQRateHigh did not fire",
        lambda: drill._firing().get("DLQRateHigh") == "firing",
        timeout_s=180,
    )
    ok = recover_and_prove(drill, broken_at)
    drill.note("Dead-letter topic: where each message came from; none of them can be sent back")
    drill.sh("uv run python -m csl.batch.dlq_redrive --stage spark 2>&1")
    drill.note("ClickHouse put them aside too")
    sql = (
        "SELECT topic, partition, offset, substring(error, 1, 90) FROM md.kafka_errors "
        f"WHERE position(raw_message, '{DRILL_MARK}') > 0 ORDER BY offset DESC LIMIT 3"
    )
    rows = clickhouse(drill, sql)
    drill.block(f"{sql}\n\n{rows}")
    return ok and len(rows.splitlines()) == len(pills)


def _variant(change: Callable[[list[dict[str, Any]]], None]) -> str:
    schema = json.loads(load("trade").text)
    change(schema["fields"])
    return json.dumps(schema)


def _rename_price(fields: list[dict[str, Any]]) -> None:
    next(f for f in fields if f["name"] == "price")["name"] = "px"


def _retype_id(fields: list[dict[str, Any]]) -> None:
    next(f for f in fields if f["name"] == "trade_id")["type"] = "string"


BREAKING: dict[str, Callable[[list[dict[str, Any]]], None]] = {
    "rename price to px": _rename_price,
    "new required field": lambda f: f.append({"name": "exchange", "type": "string"}),
    "trade_id long to string": _retype_id,
}
OPTIONAL = {"name": "exchange", "type": ["null", "string"], "default": None}


def schema_break(drill: Drill) -> bool:
    """Own topic and subject; from the live ones only the registered schema is looked up."""
    s = drill.settings
    topic = f"drill.trades.{drill.started:%H%M%S}"
    versions = f"{s.schema_registry_url}/subjects/{topic}-value/versions"
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
    ok = True

    def register(text: str) -> httpx.Response:
        body = {"schema": text, "schemaType": "AVRO"}
        return httpx.post(versions, json=body, timeout=10)

    try:
        first = register(load("trade").text)
        httpx.put(
            f"{s.schema_registry_url}/config/{topic}-value",
            json={"compatibility": COMPATIBILITY},
            timeout=10,
        ).raise_for_status()
        drill.note(f"v1 registered in the drill subject, schema id {first.json()['id']}")

        drill.lines += ["## Breaking changes", ""]
        for name, change in BREAKING.items():
            answer = register(_variant(change))
            ok &= answer.status_code == httpx.codes.CONFLICT
            message = answer.json().get("message", "")[:260]
            drill.block(f"POST {versions}   ({name})\nHTTP {answer.status_code}  {message}")

        (ROOT / "data").mkdir(exist_ok=True)  # git-ignored
        with tempfile.TemporaryDirectory(dir=ROOT / "data") as tmp:
            for name in ("trade", "quote", "dlq_envelope"):
                text = _variant(_rename_price) if name == "trade" else load(name).text
                (Path(tmp) / f"{name}.v1.avsc").write_text(text)
            Path(tmp).chmod(0o755)
            local = Path(tmp).relative_to(ROOT)
            drill.note("A producer image with the renamed field refuses to start")
            # The broker address leads nowhere: even a producer without the check could not
            # write to the live topics from here.
            out = drill.sh(
                f"{COMPOSE} run --rm --no-deps -e KAFKA_BOOTSTRAP=127.0.0.1:1"
                f" -v ./{local}:/app/schemas/avro:ro producer 2>&1 | grep -vE 'Container|^ *$'"
                "; exit ${PIPESTATUS[0]}"
            )
            ok &= "schema_not_registered" in out
            drill.note("The check that CI runs fails on the same file")
            out = drill.sh(
                "uv run python -m csl.common.schemas compat"
                f" --baseline schemas/avro --candidate {local} 2>&1"
            )
            ok &= "INCOMPATIBLE: trade" in out

        drill.lines += ["## Compatible change: a new optional field", ""]
        v2 = _variant(lambda f: f.append(OPTIONAL))
        second = register(v2)
        ok &= second.status_code == httpx.codes.OK
        drill.block(
            f"POST {versions}   (optional field exchange)\n"
            f"HTTP {second.status_code}  schema id {second.json()['id']}, version 2"
        )

        registry = SchemaRegistryClient({"url": s.schema_registry_url})
        conf = {"auto.register.schemas": False}
        serializers = {1: AvroSerializer(registry, load("trade").text, conf=conf)}
        serializers[2] = AvroSerializer(registry, v2, conf=conf)
        lines = (ROOT / "tests/fixtures/ws_sample.jsonl").read_text().splitlines()
        events = [parse_frame(x)[1] for x in lines if '"e":"trade"' in x][:9]
        producer = Producer({"bootstrap.servers": s.kafka_bootstrap})

        def send(version: int, chosen: list[Any]) -> None:
            for event in chosen:
                assert isinstance(event, TradeEvent)
                record = trade_record(event, int(time.time() * 1000), "drill")
                if version == 2:
                    record["exchange"] = "binance"
                context = SerializationContext(topic, MessageField.VALUE)
                producer.produce(topic, value=serializers[version](record, context))
            producer.flush(10)
            drill.note(f"{len(chosen)} messages written with v{version}")

        send(1, events[:3])
        send(2, events[3:6])
        ok &= _clickhouse_evolution(drill, topic, lambda: send(2, events[6:9]))
        drill.lines += ["### Spark and Iceberg", ""]
        out = drill.sh(
            f"docker exec {BATCH} flock /tmp/csl-batch.lock python -m csl.batch.demos"
            f" schema-evolution --topic {topic}" + ERRORS_ONLY,
            limit=120,
        )
        ok &= "|binance |6" in out and "|NULL    |3" in out
    finally:
        for sql in (
            "DROP VIEW IF EXISTS md.drill_mv SYNC",
            "DROP TABLE IF EXISTS md.drill_queue SYNC",
            "DROP TABLE IF EXISTS md.drill_trades SYNC",
        ):
            clickhouse(drill, sql)
        httpx.delete(f"{s.schema_registry_url}/subjects/{topic}-value", timeout=10)
        httpx.delete(f"{s.schema_registry_url}/subjects/{topic}-value?permanent=true", timeout=10)
        admin.delete_topics([topic])[topic].result()
        admin.delete_consumer_groups([topic])
        drill.note("Drill topic, subject and tables removed")
    return ok


def _clickhouse_evolution(drill: Drill, topic: str, send_more: Callable[[], None]) -> bool:
    """The order that md.trades would need: a Kafka table cannot be altered, only replaced, and
    its offsets live in the broker, so nothing is lost in between."""
    drill.lines += ["### ClickHouse", ""]

    def queue(extra: str) -> str:
        return (
            "CREATE TABLE md.drill_queue "
            f"(symbol String, trade_id Int64, price Decimal(28, 8){extra}) "
            "ENGINE = Kafka SETTINGS kafka_broker_list = 'redpanda:9092', "
            f"kafka_topic_list = '{topic}', kafka_group_name = '{topic}', "
            "kafka_format = 'AvroConfluent', "
            "format_avro_schema_registry_url = 'http://redpanda:8081', "
            "kafka_flush_interval_ms = 1000, kafka_handle_error_mode = 'stream'"
        )

    def view(extra: str) -> str:
        return (
            "CREATE MATERIALIZED VIEW md.drill_mv TO md.drill_trades AS "
            f"SELECT symbol, trade_id, price{extra} FROM md.drill_queue WHERE length(_error) = 0"
        )

    def run(*statements: str) -> None:
        for sql in statements:
            clickhouse(drill, sql)
        drill.block(";\n".join(statements) + ";")

    def rows(expected: int, sql: str) -> str:
        count = "SELECT count() FROM md.drill_trades"
        wait_until(f"{expected} rows", lambda: int(clickhouse(drill, count)) >= expected, 60, 1)
        out = clickhouse(drill, sql)
        drill.block(f"{sql}\n\n{out}")
        return out

    run(
        "CREATE TABLE md.drill_trades (symbol String, trade_id Int64, price Decimal(28, 8)) "
        "ENGINE = ReplacingMergeTree ORDER BY (symbol, trade_id)",
        queue(""),
        view(""),
    )
    drill.note("Tables that do not know the new field read both versions")
    ok = rows(6, "SELECT count() FROM md.drill_trades") == "6"
    run(
        "DROP VIEW md.drill_mv SYNC",
        "DROP TABLE md.drill_queue SYNC",
        "ALTER TABLE md.drill_trades ADD COLUMN exchange LowCardinality(Nullable(String))",
        queue(", exchange Nullable(String)"),
        view(", exchange"),
    )
    send_more()
    by_exchange = (
        "SELECT exchange, count() FROM md.drill_trades FINAL GROUP BY exchange ORDER BY exchange"
    )
    return ok and rows(9, by_exchange).split() == ["binance", "3", "\\N", "6"]


DRILLS: dict[str, tuple[str, Callable[[Drill], bool]]] = {
    "kill-spark": ("Spark is killed in the middle of a batch", kill_spark),
    "broker-restart": ("the Kafka broker restarts", broker_restart),
    "store-down": ("object storage is down for a minute", store_down),
    "ws-chaos": ("the producer loses its network", ws_chaos),
    "poison-pill": ("undecodable messages in the live topic", poison_pill),
    "schema-break": ("breaking and compatible schema changes", schema_break),
}


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("drill", choices=DRILLS)
    name = parser.parse_args().drill
    # A scheduled job may be using the memory right now: wait for it.
    if not wait_until("no free memory", enough_memory, timeout_s=600, every_s=15):
        print("not started: too little memory, see docker stats", file=sys.stderr)
        return 2
    title, run = DRILLS[name]
    drill = Drill(name.replace("-", "_"), title)
    drill.lines += [f"`make drill-{name}`, {drill.started:%Y-%m-%d %H:%M:%S} UTC", ""]
    try:
        ok = run(drill)
    except Exception as exc:
        drill.note(f"The drill itself broke: {type(exc).__name__}: {exc}")
        drill.finish(ok=False)
        raise
    return drill.finish(ok)


if __name__ == "__main__":
    sys.exit(main())
