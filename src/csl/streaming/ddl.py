"""Apply the Iceberg DDL in sql/iceberg_ddl/ (idempotent: CREATE ... IF NOT EXISTS).

CLI: python -m csl.streaming.ddl   (`make iceberg-init`)
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING

from csl.common.config import get_settings
from csl.common.logging import configure_logging, get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

DDL_DIR = Path(__file__).resolve().parents[3] / "sql" / "iceberg_ddl"


def ddl_dir() -> Path:
    for candidate in (DDL_DIR, Path("/app/sql/iceberg_ddl"), Path("sql/iceberg_ddl")):
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError("sql/iceberg_ddl directory not found")


def split_statements(text: str) -> list[str]:
    """Drop `--` comment lines and split on `;`. The DDL has no string literals with `;`."""
    lines = [line for line in text.splitlines() if not line.lstrip().startswith("--")]
    return [stmt.strip() for stmt in "\n".join(lines).split(";") if stmt.strip()]


def statements(directory: Path | None = None) -> list[str]:
    """All statements, files in name order (001_, 010_, ...)."""
    out: list[str] = []
    for path in sorted((directory or ddl_dir()).glob("*.sql")):
        out.extend(split_statements(path.read_text(encoding="utf-8")))
    return out


def apply(spark: SparkSession, directory: Path | None = None) -> int:
    """Run every statement; `${catalog}` becomes the session's default catalog name."""
    catalog = spark.conf.get("spark.sql.defaultCatalog")
    stmts = statements(directory)
    for stmt in stmts:
        spark.sql(stmt.replace("${catalog}", str(catalog)))
    log.info("iceberg_ddl_applied", statements=len(stmts))
    return len(stmts)


def main() -> int:
    from csl.streaming.session import build_session  # noqa: PLC0415

    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    spark = build_session(settings, "csl-iceberg-ddl")
    try:
        apply(spark)
        for ns in ("bronze", "silver", "gold"):
            tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()]
            log.info("namespace", namespace=ns, tables=tables)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
