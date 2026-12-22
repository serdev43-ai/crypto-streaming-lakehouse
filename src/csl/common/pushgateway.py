"""Metrics of batch jobs. A job is gone before Prometheus would scrape it, so it pushes its last
values to the Pushgateway, which keeps them until the next run replaces them."""

from __future__ import annotations

from collections.abc import Mapping

from prometheus_client import CollectorRegistry, push_to_gateway

from csl.common.logging import get_logger

log = get_logger(__name__)


def push(
    url: str, job: str, registry: CollectorRegistry, grouping: Mapping[str, str] | None = None
) -> None:
    """Replace the group (job + grouping). Monitoring must not fail the job it watches, so an
    unreachable gateway is only logged; an empty url means the job runs without one."""
    if not url:
        return
    try:
        push_to_gateway(
            url, job=job, registry=registry, grouping_key=dict(grouping or {}), timeout=5
        )
    except OSError as exc:
        log.warning("pushgateway_unreachable", job=job, error=str(exc))
