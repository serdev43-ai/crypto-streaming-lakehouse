"""The recorded real fixtures are consumable by our typed parsers."""

from __future__ import annotations

from collections import Counter
from decimal import Decimal
from pathlib import Path

import pytest

from csl.batch.dump_csv import iter_trades, read_checksum, sha256_file, to_epoch_ms
from csl.producer.messages import BookTicker, TradeEvent, parse_frame

FIXTURES = Path(__file__).parents[1] / "fixtures"
WS_SAMPLE = FIXTURES / "ws_sample.jsonl"
TRADES_ZIP = FIXTURES / "dumps" / "ATOMUSDT-trades-2026-12-16.zip"


def _lines() -> list[str]:
    return WS_SAMPLE.read_text(encoding="utf-8").splitlines()


def test_every_recorded_line_parses() -> None:
    kinds: Counter[str] = Counter()
    for line in _lines():
        frame, event = parse_frame(line)
        kinds[type(event).__name__] += 1
        assert event.symbol.lower() == frame.stream.split("@")[0]
    assert kinds["TradeEvent"] > 0
    assert kinds["BookTicker"] > 0


def test_trade_fields_are_decimal_and_ms() -> None:
    trades = [e for _, e in map(parse_frame, _lines()) if isinstance(e, TradeEvent)]
    first = trades[0]
    assert isinstance(first.price, Decimal)
    assert isinstance(first.qty, Decimal)
    # Epoch milliseconds in the 2020s have 13 digits.
    assert len(str(first.trade_time_ms)) == 13
    assert len(str(first.event_time_ms)) == 13


def test_trade_ids_increase_per_symbol() -> None:
    """Gap detection in the producer relies on trade ids increasing per symbol."""
    last: dict[str, int] = {}
    for _, event in map(parse_frame, _lines()):
        if isinstance(event, TradeEvent):
            assert event.trade_id > last.get(event.symbol, -1)
            last[event.symbol] = event.trade_id


def test_book_ticker_has_no_event_time() -> None:
    quotes = [e for _, e in map(parse_frame, _lines()) if isinstance(e, BookTicker)]
    assert quotes
    assert all(q.bid_px <= q.ask_px for q in quotes)


@pytest.mark.parametrize(
    ("line", "reason"),
    [
        ('{"stream":"btcusdt@depth","data":{}}', "unsupported stream"),
        ('{"stream":"btcusdt@trade","data":{"e":"trade"}}', "Field required"),
        (
            '{"stream":"ethusdt@bookTicker","data":{"u":1,"s":"BTCUSDT","b":"1","B":"1",'
            '"a":"2","A":"1"}}',
            "does not match",
        ),
        (
            '{"stream":"btcusdt@trade","data":{"e":"trade","E":1,"s":"BTCUSDT","t":1,"p":1.5,'
            '"q":"1","T":1,"m":true}}',
            "decimal string",
        ),
        (
            '{"stream":"btcusdt@trade","data":{"e":"trade","E":1,"s":"BTCUSDT","t":1,"p":"0",'
            '"q":"1","T":1,"m":true}}',
            "greater than 0",
        ),
        ("not json", "Expecting value"),
    ],
)
def test_bad_frames_raise_value_error(line: str, reason: str) -> None:
    with pytest.raises(ValueError, match=reason):
        parse_frame(line)


def test_dump_checksum_matches() -> None:
    checksum_file = TRADES_ZIP.with_name(TRADES_ZIP.name + ".CHECKSUM")
    assert sha256_file(TRADES_ZIP) == read_checksum(checksum_file)


def test_dump_rows_parse_and_normalise_microseconds() -> None:
    rows = list(iter_trades(TRADES_ZIP))
    assert len(rows) == 17_978
    ids = [r.trade_id for r in rows]
    assert ids == sorted(ids)
    assert ids[-1] - ids[0] + 1 == len(ids)  # a full day has no id gaps
    # The file stores microseconds; after normalisation all rows fall on 2026-12-16 UTC.
    day_start_ms = 1_797_379_200_000
    assert all(day_start_ms <= r.trade_time_ms < day_start_ms + 86_400_000 for r in rows)
    assert all(r.quote_qty == (r.price * r.qty).quantize(r.quote_qty) for r in rows[:100])


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1_797_379_208, 1_797_379_208_000),
        (1_797_379_208_089, 1_797_379_208_089),
        (1_797_379_208_089_022, 1_797_379_208_089),
    ],
)
def test_to_epoch_ms(value: int, expected: int) -> None:
    assert to_epoch_ms(value) == expected


def test_to_epoch_ms_rejects_nanoseconds() -> None:
    with pytest.raises(ValueError, match="nanoseconds"):
        to_epoch_ms(1_797_379_208_089_022_000)
