"""Avro schema files ↔ Schema Registry subjects.

Subjects follow TopicNameStrategy (`<topic>-value`), the Confluent default that ClickHouse's
AvroConfluent format and Spark consumers expect. Registration is an ops/CI step
(`make schemas-register`); the producer refuses to start unless its own schema is a registered
version, so an incompatible change is stopped by the registry before any producer can write it.

CLI:
    python -m csl.common.schemas register   # register all + set BACKWARD
    python -m csl.common.schemas check      # dry-run compatibility test, exit 1 if incompatible
    python -m csl.common.schemas compat --baseline DIR   # the same against the files in DIR (CI)
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from csl.common.config import Settings, get_settings

SCHEMA_DIR = Path(__file__).resolve().parents[3] / "schemas" / "avro"
COMPATIBILITY = "BACKWARD"
SCHEMA_NAMES = ("trade", "quote", "dlq_envelope")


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


def check_against(
    client: SchemaRegistryClient, baseline: Path, candidate: Path | None = None
) -> list[str]:
    """Names of schemas that may not replace their `baseline` version.

    CI starts with an empty registry, where `check_all` has nothing to compare with. So the
    baseline (the files of the main branch) is registered first, under throwaway subjects: the
    command is also safe to run against the live registry."""
    failures: list[str] = []
    run = uuid.uuid4().hex[:8]
    for name in SCHEMA_NAMES:
        old = load(name, baseline)
        if not old.path.exists():
            continue  # a new schema: nothing to break
        subject = f"compat-{run}-{name}"
        client.set_compatibility(subject_name=subject, level=COMPATIBILITY)
        client.register_schema(subject, Schema(old.text, "AVRO"))
        try:
            if not client.test_compatibility(subject, Schema(load(name, candidate).text, "AVRO")):
                failures.append(name)
        finally:
            client.delete_subject(subject, permanent=False)
            client.delete_subject(subject, permanent=True)
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m csl.common.schemas")
    parser.add_argument("command", choices=["register", "check", "compat"])
    parser.add_argument("--baseline", type=Path, help="compat: directory with the old .avsc files")
    parser.add_argument("--candidate", type=Path, help="compat: new files, default schemas/avro")
    args = parser.parse_args(argv)
    settings = get_settings()
    client = SchemaRegistryClient({"url": settings.schema_registry_url})
    if args.command == "register":
        for subject, schema_id in register_all(client, settings).items():
            print(f"{subject}: id={schema_id} compatibility={COMPATIBILITY}")
        return 0
    if args.command == "compat":
        if args.baseline is None or not list(args.baseline.glob("*.avsc")):
            parser.error("compat needs --baseline DIR with .avsc files")
        failures = check_against(client, args.baseline, args.candidate)
    else:
        failures = check_all(client, settings)
    for subject in failures:
        print(f"INCOMPATIBLE: {subject}", file=sys.stderr)
    print("all schemas compatible" if not failures else f"{len(failures)} incompatible")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
