"""Decode Confluent-framed Avro (magic byte 0, 4-byte schema id, Avro body) in Spark.

Spark's `from_avro` reads plain Avro with one known schema, so the framing is handled here:
the schema id is read from bytes 2-5 and each id the registry knows for the subject gets its
own `from_avro` branch (writer schema = that version, reader schema = latest). A record with a
bad magic byte, an id unknown at job start, or a corrupt body is kept in bronze with
decode_ok = false instead of failing the stream.

PERMISSIVE gotcha: for a corrupt body `from_avro` returns a struct whose fields are all NULL,
not a NULL struct, so "decoded" also requires a field the schema declares non-nullable.

Limitation: schema versions registered after the job started decode as unknown until restart.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from pyspark.sql import Column

HEADER_BYTES = 5


def registered_schemas(registry: SchemaRegistryClient, subject: str) -> dict[int, str]:
    """schema id → schema JSON for every registered version of `subject`, oldest first."""
    out: dict[int, str] = {}
    for version in registry.get_versions(subject):
        registered = registry.get_version(subject, version)
        if registered.schema_id is None or registered.schema.schema_str is None:
            raise RuntimeError(f"registry returned an incomplete version of {subject}")
        out[registered.schema_id] = registered.schema.schema_str
    if not out:
        raise RuntimeError(f"no schema registered for {subject}")
    return out


def required_field(schema_str: str) -> str:
    """First top-level field that is not a union (so never NULL in a decoded record)."""
    for field in json.loads(schema_str)["fields"]:
        if not isinstance(field["type"], list):
            return str(field["name"])
    raise ValueError("schema has no non-nullable field to detect corrupt records")


def decode_columns(value: Column, schemas: dict[int, str]) -> tuple[Column, Column]:
    """Return (schema_id, decoded struct or NULL) for a Kafka `value` column."""
    from pyspark.sql import functions as F  # noqa: PLC0415
    from pyspark.sql.avro.functions import from_avro  # noqa: PLC0415

    magic_ok = F.hex(F.substring(value, 1, 1)) == F.lit("00")
    schema_id = F.when(
        F.length(value) >= HEADER_BYTES,
        F.conv(F.hex(F.substring(value, 2, 4)), 16, 10).cast("int"),
    )
    # substring(binary, pos, len) needs a length; the body runs to the end of the value.
    body = F.substring(value, HEADER_BYTES + 1, 2_147_483_647)
    reader = schemas[max(schemas)]  # newest version = the shape bronze stores
    decoded: Column | None = None
    for sid, writer in sorted(schemas.items()):
        options = {"mode": "PERMISSIVE"}
        if writer != reader:
            options["avroSchema"] = reader
        branch = from_avro(body, writer, options)
        cond = magic_ok & (schema_id == F.lit(sid))
        decoded = F.when(cond, branch) if decoded is None else decoded.when(cond, branch)
    assert decoded is not None
    return schema_id, decoded
