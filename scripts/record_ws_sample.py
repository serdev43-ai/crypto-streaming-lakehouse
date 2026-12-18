"""Record raw Binance combined-stream messages to a JSONL file.

Why: every parser and schema in this repo is built against REAL messages, not against the docs.
Each output line is exactly one WebSocket text frame as received (no re-serialisation), so the
fixture also captures field order and string formatting of prices.

Usage:
    uv run python scripts/record_ws_sample.py --symbols btcusdt,ethusdt,atomusdt --seconds 60 \
        --out tests/fixtures/ws_sample.jsonl --max-lines 500
"""

from __future__ import annotations

import argparse
import asyncio
import json
import time
from collections import Counter
from pathlib import Path

import websockets


def build_url(base: str, symbols: list[str], streams: tuple[str, ...]) -> str:
    names = "/".join(f"{s.lower()}@{kind}" for s in symbols for kind in streams)
    return f"{base.rstrip('/')}/stream?streams={names}"


async def record(url: str, seconds: float, max_per_stream: int) -> list[str]:
    """Collect frames for `seconds`, keeping at most `max_per_stream` lines per stream name.

    Capping per stream keeps quiet symbols represented: BTC trades would otherwise fill the file.
    """
    kept: list[str] = []
    per_stream: Counter[str] = Counter()
    deadline = time.monotonic() + seconds
    async with websockets.connect(url, open_timeout=15, max_queue=4096) as ws:
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                frame = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except TimeoutError:
                break
            text = frame if isinstance(frame, str) else frame.decode()
            stream = json.loads(text).get("stream", "?")
            if per_stream[stream] < max_per_stream:
                per_stream[stream] += 1
                kept.append(text)
    for stream, n in sorted(per_stream.items()):
        print(f"{stream}: {n}")
    return kept


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", default="wss://data-stream.binance.vision")
    parser.add_argument("--symbols", default="btcusdt,ethusdt,atomusdt")
    parser.add_argument("--streams", default="trade,bookTicker")
    parser.add_argument("--seconds", type=float, default=60.0)
    parser.add_argument("--max-lines", type=int, default=500)
    parser.add_argument("--out", type=Path, default=Path("tests/fixtures/ws_sample.jsonl"))
    args = parser.parse_args()

    symbols = [s for s in args.symbols.split(",") if s]
    streams = tuple(s for s in args.streams.split(",") if s)
    url = build_url(args.base, symbols, streams)
    max_per_stream = max(1, args.max_lines // (len(symbols) * len(streams)))
    print(f"recording {url} for {args.seconds:.0f}s (<= {max_per_stream} lines per stream)")
    lines = asyncio.run(record(url, args.seconds, max_per_stream))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
    print(f"wrote {len(lines)} lines to {args.out}")


if __name__ == "__main__":
    main()
