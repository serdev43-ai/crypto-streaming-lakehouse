"""Translate sql/iceberg_ddl into the table list Terraform creates in the Glue Data Catalog.

One source of truth: the SQL that Spark runs locally. The generated tables.json is committed, so
that `terraform plan` needs no Python; a unit test fails when the two drift apart.

CLI: make glue-tables
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any

from csl.streaming.ddl import statements

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "infra/terraform/modules/lakehouse_aws/tables.json"
TYPES = {
    "bigint": "long",
    "int": "int",
    "string": "string",
    "boolean": "boolean",
    "binary": "binary",
    "double": "double",
    "date": "date",
    "timestamp": "timestamptz",  # Spark's TIMESTAMP is an instant
}
CREATE = re.compile(
    r"CREATE TABLE IF NOT EXISTS (?P<name>[\w.]+) \(\n(?P<columns>.*?)\n\)\s*USING iceberg\s*"
    r"(?:PARTITIONED BY \((?P<partition>[^\n]*)\)\s*)?TBLPROPERTIES \((?P<properties>.*)\)$",
    re.S,
)
ORDER = re.compile(r"ALTER TABLE \$\{catalog\}\.(?P<name>[\w.]+) WRITE ORDERED BY (?P<columns>.+)$")


def iceberg_type(sql: str) -> str:
    lowered = sql.lower()
    return lowered if lowered.startswith("decimal") else TYPES[lowered]


def columns_of(body: str) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for raw in body.splitlines():
        line = raw.split("--")[0].strip().rstrip(",")
        if not line:
            continue
        name, sql_type = line.split()[:2]
        out.append(
            {
                "id": len(out) + 1,
                "name": name,
                "type": iceberg_type(sql_type),
                "required": line.endswith("NOT NULL"),
            }
        )
    return out


def partitions_of(spec: str | None) -> list[dict[str, Any]]:
    out = []
    for transform, source, plain in re.findall(r"(\w+)\((\w+)\)|(\w+)", spec or ""):
        if plain:
            out.append({"source": plain, "transform": "identity", "name": plain})
        elif transform == "days":
            out.append({"source": source, "transform": "day", "name": f"{source}_day"})
        else:
            raise ValueError(f"unknown partition transform {transform}")
    return out


def tables() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for statement in statements():
        if created := CREATE.match(statement):
            namespace, name = created["name"].split(".")
            out[created["name"]] = {
                "namespace": namespace,
                "name": name,
                "columns": columns_of(created["columns"]),
                "partitions": partitions_of(created["partition"]),
                "sort": [],
                "properties": dict(re.findall(r"'([^']+)'\s*=\s*'([^']+)'", created["properties"])),
            }
        elif ordered := ORDER.match(statement):
            out[ordered["name"]]["sort"] = [c.strip() for c in ordered["columns"].split(",")]
        elif statement.startswith("CREATE TABLE"):
            raise ValueError(f"cannot translate: {statement[:80]}")
    return out


def render() -> str:
    return json.dumps(tables(), indent=2) + "\n"


def main() -> int:
    TARGET.write_text(render())
    print(f"{len(tables())} tables -> {TARGET.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
