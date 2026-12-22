"""Small result type shared by the verify_* commands: each check is OK or FAIL with a detail
line, the report is plain text (pasted into docs/evidence), and any FAIL means exit code 1."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def report(title: str, checks: Sequence[Check]) -> tuple[str, int]:
    lines = [title]
    lines += [f"{'OK  ' if c.ok else 'FAIL'} {c.name}: {c.detail}" for c in checks]
    failed = sum(1 for c in checks if not c.ok)
    lines.append(f"{len(checks) - failed}/{len(checks)} checks passed")
    return "\n".join(lines), 1 if failed else 0


def diff_rows(
    expected: Mapping[Any, Mapping[str, Any]],
    actual: Mapping[Any, Mapping[str, Any]],
    fields: Iterable[str],
) -> list[str]:
    """Human-readable differences between two keyed row sets (key → {field: value}).

    Values are compared with ==, so Decimal('1.50') equals Decimal('1.5'): both sides are
    exact, only their scale may differ between Spark and ClickHouse."""
    fields = list(fields)
    out = [f"missing {k}" for k in expected if k not in actual]
    out += [f"unexpected {k}" for k in actual if k not in expected]
    for key in expected.keys() & actual.keys():
        for f in fields:
            if expected[key][f] != actual[key][f]:
                out.append(f"{key} {f}: expected {expected[key][f]} got {actual[key][f]}")
    return sorted(out)


def missing_symbols(expected: Iterable[str], seen: Iterable[str]) -> list[str]:
    return sorted({s.upper() for s in expected} - {s.upper() for s in seen})
