"""Avro schema files ↔ Schema Registry subjects.

Subjects follow TopicNameStrategy (`<topic>-value`), the Confluent default that ClickHouse's
AvroConfluent format and Spark consumers expect. Registration is an ops/CI step
(`make schemas-register`); the producer only *reads* the latest registered version, so an
incompatible schema change is stopped by the registry before any producer can write it.

CLI:
    python -m csl.common.schemas register   # register all + set BACKWARD
    python -m csl.common.schemas check      # dry-run compatibility test, exit 1 if incompatible
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from csl.common.config import Settings, get_settings

SCHEMA_DIR = Path(__file__).resolve().parents[3] / "schemas" / "avro"
COMPATIBILITY = "BACKWARD"


@dataclass(frozen=True)
class SchemaFile:
    name: str  # logical name: trade | quote | dlq_envelope
    path: Path

    @property
    def text(self) -> str:
        # Re-dump to compact JSON so the registered string is stable across editors.
        return json.dumps(json.loads(self.path.read_text(encoding="utf-8")), separators=(",", ":"))


def schema_dir() -> Path:
    """Repo checkout path, or /app/schemas/avro inside the producer image."""
    for candidate in (SCHEMA_DIR, Path("/app/schemas/avro"), Path("schemas/avro")):
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError("schemas/avro directory not found")


def load(name: str, directory: Path | None = None) -> SchemaFile:
    return SchemaFile(name=name, path=(directory or schema_dir()) / f"{name}.v1.avsc")


def subjects(settings: Settings) -> dict[str, str]:
    """subject → schema name. The backfill topic carries the same TradeV1 records."""
    return {
        f"{settings.topic_trades}-value": "trade",
        f"{settings.topic_trades_backfill}-value": "trade",
        f"{settings.topic_quotes}-value": "quote",
        f"{settings.topic_dlq}-value": "dlq_envelope",
    }


def register_all(client: SchemaRegistryClient, settings: Settings) -> dict[str, int]:
    """Set compatibility first, then register; re-registering an identical schema is a no-op."""
    ids: dict[str, int] = {}
    for subject, name in subjects(settings).items():
        client.set_compatibility(subject_name=subject, level=COMPATIBILITY)
        ids[subject] = client.register_schema(subject, Schema(load(name).text, "AVRO"))
    return ids


def check_all(client: SchemaRegistryClient, settings: Settings) -> list[str]:
    """Return subjects whose local schema is NOT compatible with the latest registered one."""
    failures: list[str] = []
    for subject, name in subjects(settings).items():
        try:
            ok = client.test_compatibility(subject, Schema(load(name).text, "AVRO"))
        except SchemaRegistryError as exc:
            if exc.http_status_code == 404:  # new subject: nothing to be compatible with yet
                continue
            raise
        if not ok:
            failures.append(subject)
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m csl.common.schemas")
    parser.add_argument("command", choices=["register", "check"])
    args = parser.parse_args(argv)
    settings = get_settings()
    client = SchemaRegistryClient({"url": settings.schema_registry_url})
    if args.command == "register":
        for subject, schema_id in register_all(client, settings).items():
            print(f"{subject}: id={schema_id} compatibility={COMPATIBILITY}")
        return 0
    failures = check_all(client, settings)
    for subject in failures:
        print(f"INCOMPATIBLE: {subject}", file=sys.stderr)
    print("all schemas compatible" if not failures else f"{len(failures)} incompatible")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
