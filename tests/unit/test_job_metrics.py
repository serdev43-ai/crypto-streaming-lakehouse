"""Batch metrics against a real HTTP server standing in for the Pushgateway."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

from csl.batch import job_metrics
from csl.common.config import get_settings


@pytest.fixture
def gateway(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[tuple[str, str]]]:
    seen: list[tuple[str, str]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_PUT(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"])).decode()
            seen.append((self.path, body))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *_args: Any) -> None:
            return None

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("PUSHGATEWAY_URL", f"127.0.0.1:{server.server_port}")
    get_settings.cache_clear()
    yield seen
    server.shutdown()
    server.server_close()
    get_settings.cache_clear()


ARGS = ["--job", "hourly", "--step", "maintenance", "--exit-code", "1", "--seconds", "127"]


def test_every_step_has_its_own_group(gateway: list[tuple[str, str]]) -> None:
    assert job_metrics.main(ARGS) == 0
    path, body = gateway[0]
    assert path.startswith("/metrics/job/csl_batch/")
    assert "schedule/hourly" in path
    assert "step/maintenance" in path
    assert "batch_step_exit_code 1.0" in body
    assert "batch_step_duration_seconds 127.0" in body


def test_an_unreachable_gateway_does_not_fail_the_job(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PUSHGATEWAY_URL", "127.0.0.1:9")  # nothing listens on port 9
    get_settings.cache_clear()
    assert job_metrics.main(ARGS) == 0
    get_settings.cache_clear()


def test_the_runner_reports_steps_by_module_name() -> None:
    script = Path("orchestration/run_job.sh").read_text()
    assert "-m csl.batch.job_metrics" in script
    steps = [line for line in script.splitlines() if line.strip().startswith("step ")]
    assert steps
    assert all(line.strip().startswith("step python -m csl.") for line in steps)
