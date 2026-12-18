"""ShardSupervisor against a local fake Binance server that replays the real fixture."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from prometheus_client import REGISTRY
from websockets.asyncio.server import ServerConnection, serve

from csl.producer.backoff import Backoff
from csl.producer.router import Router, Topics
from csl.producer.sequencing import TradeSequencer
from csl.producer.ws_client import (
    ShardSupervisor,
    combined_url,
    is_server_shutdown,
    replay_file,
    shard,
    stream_names,
)
from tests.conftest import WS_SAMPLE, ListSink

Handler = Callable[[ServerConnection, int], Awaitable[None]]


def reconnects(reason: str) -> float:
    return REGISTRY.get_sample_value("producer_reconnects_total", {"reason": reason}) or 0.0


@asynccontextmanager
async def fake_binance(handler: Handler) -> AsyncIterator[tuple[str, list[int]]]:
    """Yields (url, connection log). Each new connection gets its 1-based number."""
    connections: list[int] = []

    async def on_connect(ws: ServerConnection) -> None:
        connections.append(len(connections) + 1)
        await handler(ws, connections[-1])

    async with serve(on_connect, "127.0.0.1", 0) as server:
        port = next(iter(server.sockets)).getsockname()[1]
        yield f"ws://127.0.0.1:{port}/stream?streams=x", connections


def make_supervisor(url: str, router: Router, stop: asyncio.Event, **kw: Any) -> ShardSupervisor:
    async def sink(text: str, recv_ms: int) -> None:
        router.handle(text, recv_ms)

    return ShardSupervisor(
        url,
        sink,
        stop,
        read_timeout_s=kw.pop("read_timeout_s", 2.0),
        open_timeout_s=2.0,
        backoff=Backoff(base_s=0.01, cap_s=0.05),
        backoff_reset_after_s=kw.pop("backoff_reset_after_s", 60.0),
        **kw,
    )


async def wait_for(predicate: Callable[[], bool], timeout: float = 10.0) -> None:
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


def unique_trades(lines: list[str]) -> int:
    return len(
        {
            (json.loads(x)["data"]["s"], json.loads(x)["data"]["t"])
            for x in lines
            if '"e":"trade"' in x
        }
    )


def assert_no_duplicates(sink: ListSink) -> None:
    trades = [(v["symbol"], v["trade_id"]) for v in sink.on("t.trades")]
    assert len(trades) == len(set(trades))


def new_router() -> tuple[Router, ListSink]:
    sink = ListSink()
    return Router(
        sink, Topics("t.trades", "t.quotes", "t.dlq"), "test", trades=TradeSequencer(grace_s=0.5)
    ), sink


async def test_reconnects_after_server_drop_without_duplicates(ws_lines: list[str]) -> None:
    half = len(ws_lines) // 2

    async def handler(ws: ServerConnection, n: int) -> None:
        if n == 1:
            for line in ws_lines[:half]:
                await ws.send(line)
            await ws.close(code=1011, reason="simulated failure")
            return
        for line in ws_lines:  # the second connection re-sends everything: overlap
            await ws.send(line)
        await ws.wait_closed()

    router, sink = new_router()
    before = reconnects("connection_lost") + reconnects("server_closed")
    stop = asyncio.Event()
    async with fake_binance(handler) as (url, conns):
        sup = make_supervisor(url, router, stop)
        task = asyncio.create_task(sup.run())
        await wait_for(lambda: len(sink.on("t.trades")) == unique_trades(ws_lines))
        stop.set()
        await task
    assert conns == [1, 2]
    assert reconnects("connection_lost") + reconnects("server_closed") == before + 1
    assert_no_duplicates(sink)
    assert sink.on("t.dlq") == []


async def test_read_timeout_triggers_reconnect(ws_lines: list[str]) -> None:
    async def handler(ws: ServerConnection, n: int) -> None:
        await ws.send(ws_lines[0])
        if n == 1:
            await ws.wait_closed()  # silent but connected: a half-dead link
        await ws.wait_closed()

    router, _ = new_router()
    before = reconnects("read_timeout")
    stop = asyncio.Event()
    async with fake_binance(handler) as (url, conns):
        task = asyncio.create_task(make_supervisor(url, router, stop, read_timeout_s=0.3).run())
        await wait_for(lambda: len(conns) >= 2)
        stop.set()
        await task
    assert reconnects("read_timeout") >= before + 1


async def _stream_forever(
    ws: ServerConnection, lines: list[str], extra: list[str] | None = None
) -> None:
    for i, line in enumerate(lines):
        await ws.send(line)
        if extra and i == 5:
            for e in extra:
                await ws.send(e)
        await asyncio.sleep(0.005)
    await ws.wait_closed()


async def test_rotation_is_make_before_break(ws_lines: list[str]) -> None:
    open_now: list[int] = []
    max_open = 0

    async def handler(ws: ServerConnection, n: int) -> None:
        nonlocal max_open
        open_now.append(n)
        max_open = max(max_open, len(open_now))
        try:
            await _stream_forever(ws, ws_lines)
        finally:
            open_now.remove(n)

    router, sink = new_router()
    before = reconnects("rotation")
    stop = asyncio.Event()
    async with fake_binance(handler) as (url, conns):
        sup = make_supervisor(url, router, stop, rotate_after_s=0.4)
        task = asyncio.create_task(sup.run())
        await wait_for(lambda: reconnects("rotation") >= before + 1 and len(open_now) == 1)
        stop.set()
        await task
    assert max_open == 2  # the new session was open before the old one closed
    assert len(conns) >= 2
    assert_no_duplicates(sink)


async def test_server_shutdown_notice_rotates_early(ws_lines: list[str]) -> None:
    notice = json.dumps(
        {"stream": "!serverShutdown", "data": {"e": "serverShutdown", "E": 1, "T": 2}}
    )

    async def handler(ws: ServerConnection, n: int) -> None:
        await _stream_forever(ws, ws_lines, extra=[notice] if n == 1 else None)

    router, sink = new_router()
    before = reconnects("server_shutdown")
    stop = asyncio.Event()
    async with fake_binance(handler) as (url, conns):
        task = asyncio.create_task(make_supervisor(url, router, stop).run())
        await wait_for(lambda: reconnects("server_shutdown") >= before + 1)
        stop.set()
        await task
    assert len(conns) == 2
    assert sink.on("t.dlq") == []  # the notice is control traffic, not a bad message


async def test_unreachable_server_backs_off_until_stopped() -> None:
    router, _ = new_router()
    before = reconnects("connect_error")
    stop = asyncio.Event()
    sup = make_supervisor("ws://127.0.0.1:9/stream?streams=x", router, stop)
    task = asyncio.create_task(sup.run())
    await wait_for(lambda: sup.backoff.attempt >= 3)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    assert reconnects("connect_error") >= before + 3


async def test_replay_file_feeds_the_sink(ws_lines: list[str]) -> None:
    received: list[str] = []

    async def sink(text: str, recv_ms: int) -> None:
        received.append(text)

    sent = await replay_file(WS_SAMPLE, sink, asyncio.Event(), speed=0)
    assert sent == len(ws_lines) == len(received)


async def test_replay_respects_event_time_spacing(tmp_path: Path) -> None:
    lines = [
        json.dumps({"stream": "btcusdt@trade", "data": {"E": 1_000}}),
        json.dumps({"stream": "btcusdt@trade", "data": {"E": 1_200}}),
    ]
    path = tmp_path / "two.jsonl"
    path.write_text("\n".join(lines) + "\n")
    stamps: list[float] = []

    async def sink(text: str, recv_ms: int) -> None:
        stamps.append(asyncio.get_running_loop().time())

    await replay_file(path, sink, asyncio.Event(), speed=2.0)  # 200 ms / 2 = 100 ms
    assert stamps[1] - stamps[0] == pytest.approx(0.1, abs=0.05)


def test_urls_and_sharding() -> None:
    names = stream_names(["BTCUSDT", "ethusdt"], ["trade", "bookTicker"])
    assert names == ["btcusdt@trade", "btcusdt@bookTicker", "ethusdt@trade", "ethusdt@bookTicker"]
    assert (
        combined_url("wss://x/", names[:2])
        == "wss://x/stream?streams=btcusdt@trade/btcusdt@bookTicker"
    )
    assert shard(names, 3) == [names[:3], names[3:]]
    assert shard(names, 1024) == [names]
    with pytest.raises(ValueError):
        shard(names, 0)
    with pytest.raises(ValueError):
        combined_url("wss://x", [])


def test_server_shutdown_detection(ws_lines: list[str]) -> None:
    assert is_server_shutdown('{"stream":"!serverShutdown","data":{"e":"serverShutdown"}}')
    assert not any(is_server_shutdown(line) for line in ws_lines)
