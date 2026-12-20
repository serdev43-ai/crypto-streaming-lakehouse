from __future__ import annotations

import itertools
from datetime import UTC, datetime, timedelta

import pytest

from csl.batch.reaggregate_late import chunks, parse_time
from csl.streaming.gold import US


def test_parse_time_defaults_to_utc() -> None:
    assert parse_time("2026-12-19T10:00") == datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    assert parse_time("2026-12-19T12:00+02:00") == datetime(2026, 12, 19, 10, 0, tzinfo=UTC)


def test_chunks_cover_the_range_hour_by_hour_without_gaps_or_overlap() -> None:
    start = datetime(2026, 12, 19, 10, 0, 30, tzinfo=UTC)  # floored to 10:00
    end = start + timedelta(hours=2, minutes=15)
    parts = list(chunks(start, end))
    assert len(parts) == 3
    assert parts[0][0] == int(datetime(2026, 12, 19, 10, tzinfo=UTC).timestamp()) * US
    assert parts[-1][1] == int(end.timestamp() * US) - 1
    for (_, hi), (lo, _) in itertools.pairwise(parts):
        assert lo == hi + 1
    assert all(hi - lo < 3600 * US for lo, hi in parts)


def test_chunks_reject_an_empty_range() -> None:
    t = datetime(2026, 12, 19, tzinfo=UTC)
    with pytest.raises(ValueError, match="after"):
        list(chunks(t, t))
