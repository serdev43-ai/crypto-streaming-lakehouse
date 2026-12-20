"""Run one Spark SQL statement against the lakehouse and print the result.

CLI: python -m csl.streaming.sql "SELECT count(*) FROM silver.trades"   (`make sql q=...`)
"""

from __future__ import annotations

import sys

from csl.common.config import get_settings
from csl.streaming.session import build_session


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        print('usage: python -m csl.streaming.sql "<statement>"', file=sys.stderr)
        return 2
    settings = get_settings()
    spark = build_session(settings, "csl-sql", {"spark.master": "local[2]"})
    try:
        spark.sql(args[0]).show(100, truncate=False)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
