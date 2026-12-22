"""Download daily dump files from data.binance.vision: checksum first, one file at a time."""

from __future__ import annotations

import time
import urllib.error
import urllib.request
import zipfile
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

from csl.batch.dump_csv import sha256_file
from csl.common.logging import get_logger

log = get_logger(__name__)

BASE_URL = "https://data.binance.vision/data/spot/daily"
TIMEOUT_S = 30.0
ATTEMPTS = 4


class DumpNotPublishedError(RuntimeError):
    """404: the file for this day does not exist (yet). Files appear ~02:40 UTC the next day."""


class ChecksumMismatchError(RuntimeError):
    pass


@dataclass(frozen=True)
class DumpFile:
    kind: str  # trades | klines
    symbol: str  # upper-case
    day: date

    @property
    def name(self) -> str:
        middle = "1m" if self.kind == "klines" else self.kind
        return f"{self.symbol}-{middle}-{self.day:%Y-%m-%d}.zip"

    @property
    def url(self) -> str:
        folder = f"{self.kind}/{self.symbol}" + ("/1m" if self.kind == "klines" else "")
        return f"{BASE_URL}/{folder}/{self.name}"


Opener = Callable[..., Any]


def _get(
    url: str,
    target: Path,
    opener: Opener = urllib.request.urlopen,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """GET to a file with retries. Written to `.part` first, so a broken download is never
    mistaken for a complete file."""
    part = target.with_suffix(target.suffix + ".part")
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with opener(url, timeout=TIMEOUT_S) as response, part.open("wb") as out:
                while chunk := response.read(1 << 20):
                    out.write(chunk)
            part.replace(target)
            return
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                raise DumpNotPublishedError(url) from exc
            error: Exception = exc
        except OSError as exc:  # URLError, timeouts, connection resets
            error = exc
        if attempt == ATTEMPTS:
            raise RuntimeError(f"download failed after {ATTEMPTS} attempts: {url}") from error
        log.warning("download_retry", url=url, attempt=attempt, error=str(error))
        sleep(2.0**attempt)


def published_sha256(dump: DumpFile, cache: Path, get: Callable[[str, Path], None] = _get) -> str:
    """The checksum file is ~100 bytes: enough to tell whether the zip was already loaded."""
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / f"{dump.name}.CHECKSUM"
    get(f"{dump.url}.CHECKSUM", path)
    return path.read_text(encoding="utf-8").split()[0].lower()


def download(
    dump: DumpFile, sha256: str, cache: Path, get: Callable[[str, Path], None] = _get
) -> Path:
    """The verified zip, from the cache if it is already there."""
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / dump.name
    if not path.exists() or sha256_file(path) != sha256:
        get(dump.url, path)
        actual = sha256_file(path)
        if actual != sha256:
            path.unlink()
            raise ChecksumMismatchError(f"{dump.name}: expected {sha256}, got {actual}")
    return path


def extract(zip_path: Path) -> Path:
    """The single CSV inside, next to the zip: Spark cannot read zip archives."""
    with zipfile.ZipFile(zip_path) as zf:
        (member,) = zf.namelist()
        if Path(member).name != member:
            raise ValueError(f"unexpected path in {zip_path.name}: {member}")
        return Path(zf.extract(member, zip_path.parent))
