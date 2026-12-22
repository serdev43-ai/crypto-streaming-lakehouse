"""Report the result of one scheduled step to Prometheus. Called by orchestration/run_job.sh.

A failed step used to be visible only in the container log (the maintenance run of
2026-12-22 16:10 was found by reading it). The runner reports, not the step itself, so a step that
crashes or is OOM-killed is reported too.

CLI: python -m csl.batch.job_metrics --job hourly --step maintenance --exit-code 1 --seconds 127
"""

from __future__ import annotations

import argparse
import sys
import time

from prometheus_client import CollectorRegistry, Gauge

from csl.common.config import get_settings
from csl.common.logging import configure_logging
from csl.common.pushgateway import push


def step_registry(exit_code: int, seconds: float, finished_at: float) -> CollectorRegistry:
    registry = CollectorRegistry()
    Gauge("batch_step_exit_code", "Exit code of the last run, 0 = success", registry=registry).set(
        exit_code
    )
    Gauge("batch_step_duration_seconds", "Wall time of the last run", registry=registry).set(
        seconds
    )
    Gauge(
        "batch_step_finished_timestamp_seconds", "When the last run ended", registry=registry
    ).set(finished_at)
    return registry


def main(argv: list[str] | None = None) -> int:
    settings = get_settings()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--job", required=True)
    parser.add_argument("--step", required=True)
    parser.add_argument("--exit-code", type=int, required=True)
    parser.add_argument("--seconds", type=float, required=True)
    args = parser.parse_args(argv)
    configure_logging(settings.log_level, json=settings.log_json)
    registry = step_registry(args.exit_code, args.seconds, time.time())
    # One group per step: a push replaces its whole group, so steps must not share one.
    push(settings.pushgateway_url, "csl_batch", registry, {"schedule": args.job, "step": args.step})
    return 0


if __name__ == "__main__":
    sys.exit(main())
