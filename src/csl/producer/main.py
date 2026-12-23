"""Producer entrypoint: `python -m csl.producer.main`.

Task layout (one asyncio loop):
    ShardSupervisor(s) ──frames──▶ bounded asyncio.Queue ──▶ writer task ──▶ Router ──▶ Kafka
    housekeeping task: gap reports, last-message-age gauges, librdkafka callbacks
    HTTP thread: /metrics (Prometheus) and /healthz

The queue decouples reading from writing: a slow broker never makes us miss a WebSocket ping,
and a full queue is measured (`producer_queue_full_wait_seconds_total`), never silently dropped.
On SIGTERM: stop readers, drain the queue, flush librdkafka with a timeout, exit.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from csl.common.config import Settings, get_settings
from csl.common.logging import configure_logging, get_logger
from csl.producer import metrics
from csl.producer.backoff import Backoff
from csl.producer.kafka_sink import KafkaSink, SchemaNotRegisteredError, default_producer_id
from csl.producer.router import GapLog, RecordSink, Router, Topics
from csl.producer.sequencing import TradeSequencer
from csl.producer.ws_client import (
    ShardSupervisor,
    combined_url,
    connected_sessions,
    replay_file,
    shard,
    stream_names,
)

log = get_logger("csl.producer.main")

_STOP_ITEM: tuple[str, int] = ("", -1)


class Health:
    """State read by the HTTP thread; plain attribute reads are safe enough for a health probe."""

    def __init__(self, mode: str, max_age_s: float) -> None:
        self.mode = mode
        self.max_age_s = max_age_s
        self.last_frame_at: float | None = None
        self.writer_alive = False
        self.replay_done = False

    def snapshot(self) -> tuple[bool, dict[str, Any]]:
        age = None if self.last_frame_at is None else round(time.time() - self.last_frame_at, 1)
        connected = connected_sessions() > 0
        if self.mode == "replay":
            ok = self.writer_alive
        else:
            ok = self.writer_alive and connected and age is not None and age < self.max_age_s
        return ok, {
            "ok": ok,
            "mode": self.mode,
            "ws_connected": connected,
            "last_message_age_s": age,
            "writer_alive": self.writer_alive,
            "replay_done": self.replay_done,
        }


def start_http_server(port: int, health: Health) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path.startswith("/metrics"):
                body, status, ctype = generate_latest(), 200, CONTENT_TYPE_LATEST
            elif self.path.startswith("/healthz"):
                ok, info = health.snapshot()
                body, status, ctype = (
                    json.dumps(info).encode(),
                    200 if ok else 503,
                    "application/json",
                )
            else:
                body, status, ctype = b"not found\n", 404, "text/plain"
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:
            return  # scrapes every few seconds would flood the logs

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()
    return server


class Producer:
    def __init__(self, settings: Settings, sink: RecordSink, producer_id: str) -> None:
        self.settings = settings
        self.sink = sink
        self.stop = asyncio.Event()
        self.queue: asyncio.Queue[tuple[str, int]] = asyncio.Queue(maxsize=settings.queue_max)
        self.health = Health(settings.producer_source, settings.health_max_message_age_s)
        self.router = Router(
            sink,
            Topics(settings.topic_trades, settings.topic_quotes, settings.topic_dlq),
            producer_id,
            trades=TradeSequencer(grace_s=settings.gap_grace_s),
            gap_log=GapLog(Path(settings.gaps_file)),
        )

    async def enqueue(self, text: str, recv_ms: int) -> None:
        self.health.last_frame_at = time.time()
        if self.queue.full():
            started = time.monotonic()
            await self.queue.put((text, recv_ms))
            waited = time.monotonic() - started
            metrics.QUEUE_FULL_WAIT.inc(waited)
            log.warning("queue_full", waited_s=round(waited, 3), depth=self.queue.qsize())
        else:
            self.queue.put_nowait((text, recv_ms))

    async def writer(self) -> None:
        self.health.writer_alive = True
        try:
            while True:
                text, recv_ms = await self.queue.get()
                if recv_ms < 0:  # sentinel: readers are done and the queue is drained
                    return
                self.router.handle(text, recv_ms)
                metrics.QUEUE_DEPTH.set(self.queue.qsize())
        finally:
            self.health.writer_alive = False

    async def housekeeping(self) -> None:
        while not self.stop.is_set():
            self.router.check_gaps()
            self.sink.poll(0)
            now = time.time()
            for symbol, seen in self.router.last_seen.items():
                metrics.LAST_MESSAGE_AGE.labels(symbol=symbol).set(now - seen)
            metrics.QUEUE_DEPTH.set(self.queue.qsize())
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.stop.wait(), timeout=1.0)

    def readers(self) -> list[asyncio.Task[Any]]:
        s = self.settings
        if s.producer_source == "replay":
            return [asyncio.create_task(self._replay(), name="replay")]
        names = stream_names(s.symbols, s.streams)
        tasks = []
        for i, chunk in enumerate(shard(names, s.max_streams_per_connection)):
            sup = ShardSupervisor(
                combined_url(s.ws_base_url, chunk),
                self.enqueue,
                self.stop,
                read_timeout_s=s.ws_read_timeout_s,
                open_timeout_s=s.ws_open_timeout_s,
                rotate_after_s=s.ws_rotate_after_s,
                backoff=Backoff(s.backoff_base_s, s.backoff_cap_s),
                backoff_reset_after_s=s.backoff_reset_after_s,
                name=f"shard-{i}",
            )
            log.info("shard_configured", shard=i, streams=len(chunk))
            tasks.append(asyncio.create_task(sup.run(), name=f"shard-{i}"))
        return tasks

    async def _replay(self) -> None:
        sent = await replay_file(
            Path(self.settings.replay_file), self.enqueue, self.stop, self.settings.replay_speed
        )
        self.health.replay_done = True
        log.info("replay_done", frames=sent, file=self.settings.replay_file)

    async def run(self) -> None:
        writer = asyncio.create_task(self.writer(), name="writer")
        house = asyncio.create_task(self.housekeeping(), name="housekeeping")
        readers = self.readers()
        await self.stop.wait()
        log.info("shutdown_started", queued=self.queue.qsize())
        await asyncio.gather(*readers, return_exceptions=True)
        await self.queue.put(_STOP_ITEM)
        await writer
        self.router.check_gaps()
        await house
        remaining = await asyncio.to_thread(self.sink.flush, 15.0)
        log.info("shutdown_done", unflushed=remaining)


async def amain(settings: Settings) -> None:
    producer_id = settings.producer_id or default_producer_id()
    sink = KafkaSink(
        settings,
        {
            settings.topic_trades: "trade",
            settings.topic_quotes: "quote",
            settings.topic_dlq: "dlq_envelope",
        },
        client_id=producer_id,
    )
    producer = Producer(settings, sink, producer_id)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, producer.stop.set)
    server = start_http_server(settings.metrics_port, producer.health)
    log.info(
        "producer_starting",
        producer_id=producer_id,
        source=settings.producer_source,
        symbols=len(settings.symbols),
        kafka=settings.kafka_bootstrap,
    )
    try:
        await producer.run()
    finally:
        server.shutdown()


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, json=settings.log_json)
    try:
        asyncio.run(amain(settings))
    except SchemaNotRegisteredError as exc:
        # Nothing was sent. One clear line instead of a traceback; ProducerDisconnected fires.
        log.error("schema_not_registered", error=str(exc))
        sys.exit(1)


if __name__ == "__main__":
    main()
