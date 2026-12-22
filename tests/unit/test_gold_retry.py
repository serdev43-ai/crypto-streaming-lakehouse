from __future__ import annotations

from typing import Any

import pytest

from csl.streaming.gold import merge_with_retry


class FakeSpark:
    def __init__(self, errors: list[Exception]) -> None:
        self.errors = errors
        self.calls = 0

    def sql(self, _statement: str) -> None:
        self.calls += 1
        if self.errors:
            raise self.errors.pop(0)


def _run(errors: list[Exception]) -> FakeSpark:
    spark: Any = FakeSpark(errors)
    merge_with_retry(spark, "MERGE", attempts=3, pause_s=0)
    return spark


def test_a_commit_conflict_is_retried() -> None:
    conflict = RuntimeError("org.apache.iceberg.exceptions.ValidationException: Found conflicting")
    assert _run([conflict, conflict]).calls == 3
    with pytest.raises(RuntimeError, match="conflicting"):
        _run([conflict, conflict, conflict])


def test_other_errors_are_not_retried() -> None:
    spark: Any = FakeSpark([RuntimeError("AnalysisException: no such column")])
    with pytest.raises(RuntimeError, match="no such column"):
        merge_with_retry(spark, "MERGE", pause_s=0)
    assert spark.calls == 1
