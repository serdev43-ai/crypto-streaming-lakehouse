"""Readers for data.binance.vision daily dump files (headerless CSV inside a zip).

Current spot dumps carry microsecond timestamps (observed in the 2026-12-16 files), older ones
milliseconds; we detect the unit by magnitude per value instead of hard-coding it, so old and
new files both work.
"""

from __future__ import annotations

import csv
import hashlib
import io
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

# Epoch values for 2001..2286 fall in these ranges, so the digit count tells the unit apart.
_MS_MAX = 10**13
_US_MAX = 10**16


def to_epoch_ms(value: int) -> int:
    """Normalise an epoch timestamp in s, ms or µs to milliseconds."""
    if value < 10**10:
        return value * 1000
    if value < _MS_MAX:
        return value
    if value < _US_MAX:
        return value // 1000
    raise ValueError(f"timestamp {value} looks like nanoseconds or garbage")


@dataclass(frozen=True, slots=True)
class DumpTrade:
    """One row of `<SYMBOL>-trades-<DATE>.csv`."""

    trade_id: int
    price: Decimal
    qty: Decimal
    quote_qty: Decimal
    trade_time_ms: int
    buyer_is_maker: bool
    is_best_match: bool


def _bool(value: str) -> bool:
    if value not in ("True", "False"):
        raise ValueError(f"expected True/False, got {value!r}")
    return value == "True"


def read_checksum(path: Path) -> str:
    """`.CHECKSUM` files hold `<sha256>  <filename>`."""
    return path.read_text(encoding="utf-8").split()[0].lower()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def iter_trades(zip_path: Path) -> Iterator[DumpTrade]:
    """Stream rows from the single CSV inside a trades zip without extracting it to disk."""
    with zipfile.ZipFile(zip_path) as zf:
        (member,) = zf.namelist()
        with zf.open(member) as raw:
            for row in csv.reader(io.TextIOWrapper(raw, encoding="utf-8")):
                if len(row) != 7:
                    raise ValueError(f"{member}: expected 7 columns, got {len(row)}: {row}")
                yield DumpTrade(
                    trade_id=int(row[0]),
                    price=Decimal(row[1]),
                    qty=Decimal(row[2]),
                    quote_qty=Decimal(row[3]),
                    trade_time_ms=to_epoch_ms(int(row[4])),
                    buyer_is_maker=_bool(row[5]),
                    is_best_match=_bool(row[6]),
                )
