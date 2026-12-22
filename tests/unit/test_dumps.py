from __future__ import annotations

import io
import json
import shutil
import urllib.error
from datetime import UTC, date, datetime
from decimal import Decimal
from email.message import Message
from pathlib import Path
from typing import Any

import pytest

from csl.batch import dumps, guard
from csl.batch.backfill_dumps import DayIds, check_layout, days, gap_log_total, symbols_with_gaps
from csl.batch.dumps import DumpFile
from csl.batch.reconcile import Candle, classify, compare, markdown, read_klines

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "dumps"
DAY = date(2026, 12, 16)
TRADES = DumpFile("trades", "ATOMUSDT", DAY)
KLINES = DumpFile("klines", "ATOMUSDT", DAY)


def test_urls_match_the_published_layout() -> None:
    base = "https://data.binance.vision/data/spot/daily"
    assert TRADES.url == f"{base}/trades/ATOMUSDT/ATOMUSDT-trades-2026-12-16.zip"
    assert KLINES.url == f"{base}/klines/ATOMUSDT/1m/ATOMUSDT-1m-2026-12-16.zip"


def _from_fixtures(url: str, target: Path) -> None:
    shutil.copy(FIXTURES / url.rsplit("/", 1)[1], target)


def test_download_verifies_the_checksum_and_uses_the_cache(tmp_path: Path) -> None:
    calls: list[str] = []

    def get(url: str, target: Path) -> None:
        calls.append(url)
        _from_fixtures(url, target)

    sha = dumps.published_sha256(TRADES, tmp_path, get)
    path = dumps.download(TRADES, sha, tmp_path, get)
    dumps.download(TRADES, sha, tmp_path, get)
    assert calls == [f"{TRADES.url}.CHECKSUM", TRADES.url]
    csv_path = dumps.extract(path)
    assert csv_path.name == "ATOMUSDT-trades-2026-12-16.csv"
    check_layout(path, DAY)
    with pytest.raises(ValueError, match="first trade is on"):
        check_layout(path, date(2026, 12, 17))


def test_a_corrupt_download_is_deleted(tmp_path: Path) -> None:
    def get(_url: str, target: Path) -> None:
        target.write_bytes(b"not a zip")

    with pytest.raises(dumps.ChecksumMismatchError):
        dumps.download(TRADES, "0" * 64, tmp_path, get)
    assert not (tmp_path / TRADES.name).exists()


class _Response(io.BytesIO):
    def __enter__(self) -> _Response:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def test_get_retries_network_errors_but_not_404(tmp_path: Path) -> None:
    waits: list[float] = []
    outcomes: list[Any] = [TimeoutError("slow"), urllib.error.URLError("reset"), _Response(b"ok")]

    def opener(_url: str, timeout: float) -> Any:
        assert timeout == dumps.TIMEOUT_S
        result = outcomes.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    dumps._get("https://x/f", tmp_path / "f", opener, waits.append)
    assert (tmp_path / "f").read_bytes() == b"ok"
    assert waits == [2.0, 4.0]

    outcomes[:] = [urllib.error.HTTPError("https://x/f", 404, "nope", Message(), None)]
    with pytest.raises(dumps.DumpNotPublishedError):
        dumps._get("https://x/f", tmp_path / "g", opener, waits.append)

    outcomes[:] = [TimeoutError("slow")] * dumps.ATTEMPTS
    with pytest.raises(RuntimeError, match="after 4 attempts"):
        dumps._get("https://x/f", tmp_path / "h", opener, waits.append)
    assert not (tmp_path / "h").exists()


def test_only_finished_days() -> None:
    today = date(2026, 12, 22)
    assert days(date(2026, 12, 20), date(2026, 12, 21), today) == [
        date(2026, 12, 20),
        date(2026, 12, 21),
    ]
    with pytest.raises(ValueError, match="before today"):
        days(date(2026, 12, 21), today, today)
    with pytest.raises(ValueError, match="before --start"):
        days(date(2026, 12, 21), date(2026, 12, 20), today)


def test_missing_ids_use_the_neighbouring_days() -> None:
    # Ids 100..199 belong to the day; previous day ended at 99, next one starts at 200.
    assert DayIds(100, 199, 100, 99, 200).missing() == 0
    assert DayIds(100, 199, 97, 99, 200).missing() == 3
    # The laptop slept until id 150: only the previous day's last id reveals it.
    assert DayIds(150, 199, 50, 99, 200).missing() == 50
    # Contiguous, but nobody knows where the day starts: not provably complete.
    assert DayIds(150, 199, 50).missing() is None
    assert DayIds(None, None, 0).missing() is None
    ids = {"A": DayIds(100, 199, 100, 99, 200), "B": DayIds(100, 199, 97, 99, 200)}
    assert symbols_with_gaps(ids, ["A", "B", "C"]) == ["B", "C"]


def test_gap_log_is_summed_per_symbol_and_day(tmp_path: Path) -> None:
    path = tmp_path / "gaps.jsonl"
    at = int(datetime(2026, 12, 21, 15, tzinfo=UTC).timestamp() * 1000)
    rows = [
        {"symbol": "BTCUSDT", "missing": 2, "detected_at_ms": at},
        {"symbol": "BTCUSDT", "missing": 5, "detected_at_ms": at},
        {"symbol": "BTCUSDT", "missing": 9, "detected_at_ms": at + 24 * 3600 * 1000},
    ]
    path.write_text("\n".join(json.dumps(r) for r in rows))
    assert gap_log_total(path, date(2026, 12, 21)) == {"BTCUSDT": 7}
    assert gap_log_total(tmp_path / "none", date(2026, 12, 21)) == {}


def test_batch_writes_stay_behind_the_stream() -> None:
    position = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
    guard.check_behind(datetime(2026, 12, 22, 11, 55, tzinfo=UTC), position)
    guard.check_behind(datetime(2026, 12, 22, 11, 55, tzinfo=UTC), None)
    with pytest.raises(guard.TooCloseToStreamError, match="has only reached"):
        guard.check_behind(datetime(2026, 12, 22, 11, 56, tzinfo=UTC), position)


def _candle(count: int, volume: str = "10") -> Candle:
    one = Decimal(1)
    return Candle(one, one, one, one, Decimal(volume), count)


def test_every_difference_gets_a_reason() -> None:
    assert classify(_candle(5), _candle(5, "10.00000000")) is None
    assert classify(_candle(0, "0"), None) is None, "a minute without trades is not a gap"
    assert classify(_candle(5), None) == "missing_window"
    assert classify(_candle(5), _candle(4, "9")) == "missing_trades"
    assert classify(_candle(5), _candle(5, "9")) == "unexplained"
    assert classify(_candle(5), _candle(6, "11")) == "unexplained"


def test_reconciliation_of_a_real_day_against_itself() -> None:
    official = read_klines(FIXTURES / KLINES.name)
    assert len(official) == 1440
    traded = {m: c for m, c in official.items() if c.trade_count}
    assert sum(c.trade_count for c in official.values()) == 17_978  # rows of the trades dump
    assert compare("ATOMUSDT", official, traded).minutes_equal == 1440

    broken = dict(traded)
    first, second = sorted(broken)[:2]
    del broken[first]
    broken[second] = _candle(official[second].trade_count, "1")
    broken[1] = _candle(1)  # a minute the exchange does not have
    result = compare("ATOMUSDT", official, broken)
    assert result.minutes_equal == 1438
    assert result.reasons == {"missing_window": 1, "missing_trades": 0, "unexplained": 2}
    text = markdown(DAY, datetime(2026, 12, 22, tzinfo=UTC), [result])
    assert "| ATOMUSDT | 1438 / 1440 | 1 | 0 | 2 |" in text
    assert "Unexplained examples" in text
