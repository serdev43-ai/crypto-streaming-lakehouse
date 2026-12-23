"""Dashboards, alerts, scrape config and docs/metrics.md must agree with each other.

A renamed metric breaks a panel silently ("No data"). These tests catch it without a running
stack; `make verify-dashboards` checks the live queries.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
DASHBOARDS = sorted((ROOT / "compose/grafana/dashboards").glob("*.json"))
RULES = sorted((ROOT / "compose/prometheus/rules").glob("*.yml"))
METRIC = re.compile(
    r"\b(?:producer|spark_query|silver|gold|dq|batch_step|iceberg_table|host_disk|docker_vm"
    r"|redpanda|garage|ClickHouse(?:ProfileEvents|Metrics))_\w+|csl:\w+"
)
# Label values that look like metric names.
NOT_METRICS = {f"{layer}_{kind}" for layer in ("silver", "gold") for kind in ("trades", "quotes")}


def rules() -> list[dict[str, Any]]:
    return [
        rule
        for path in RULES
        for group in yaml.safe_load(path.read_text())["groups"]
        for rule in group["rules"]
    ]


def metrics_in(expr: str) -> set[str]:
    found = set(METRIC.findall(expr)) - NOT_METRICS
    return {re.sub(r"_(bucket|sum|count)$", "", m) for m in found}


def used_metrics() -> dict[str, str]:
    """Metric → where it is used."""
    used: dict[str, str] = {}
    for path in DASHBOARDS:
        for panel in json.loads(path.read_text())["panels"]:
            for target in panel.get("targets", []):
                for metric in metrics_in(target.get("expr", "")):
                    used[metric] = f"{path.name}: {panel['title']}"
    for rule in rules():
        for metric in metrics_in(rule["expr"]):
            used[metric] = str(rule.get("alert") or rule["record"])
    return used


def test_every_used_metric_is_documented() -> None:
    documented = set(
        re.findall(r"`([\w:]+)(?:\{[^`]*\})?`", (ROOT / "docs/metrics.md").read_text())
    )
    used = used_metrics()
    assert len(used) > 25  # the regex still finds them
    assert {m: where for m, where in used.items() if m not in documented} == {}


def test_every_alert_is_documented_and_has_a_test() -> None:
    names = {r["alert"] for r in rules() if "alert" in r}
    docs = (ROOT / "docs/metrics.md").read_text().split("## Alerts")[1]
    cases = (ROOT / "compose/prometheus/tests/alerts_test.yml").read_text()
    assert {n for n in names if n not in docs} == set()
    assert {n for n in names if f"alertname: {n}" not in cases} == set()


def test_third_party_metrics_survive_the_keep_lists() -> None:
    config = yaml.safe_load((ROOT / "compose/prometheus/prometheus.yml").read_text())
    keep = {
        job["job_name"]: rule["regex"]
        for job in config["scrape_configs"]
        for rule in job.get("metric_relabel_configs", [])
        if rule["action"] == "keep"
    }
    jobs = {"redpanda": "redpanda", "garage": "garage", "ClickHouse": "clickhouse"}
    checked = 0
    for metric in used_metrics():
        job = next((j for prefix, j in jobs.items() if metric.startswith(prefix)), None)
        if job:
            checked += 1
            assert re.fullmatch(keep[job], metric), f"{metric} is dropped by job {job}"
    assert checked >= 6


@pytest.mark.parametrize("path", DASHBOARDS, ids=lambda p: p.stem)
def test_dashboards_use_only_provisioned_datasources(path: Path) -> None:
    source = ROOT / "compose/grafana/provisioning/datasources/datasources.yml"
    known = {d["uid"]: d["type"] for d in yaml.safe_load(source.read_text())["datasources"]}
    dashboard = json.loads(path.read_text())
    ids = [p["id"] for p in dashboard["panels"]]
    assert len(ids) == len(set(ids))
    for panel in dashboard["panels"]:
        for target in panel.get("targets", []):
            ref = target["datasource"]
            assert known.get(ref["uid"]) == ref["type"], panel["title"]


def test_every_alert_links_to_a_runbook() -> None:
    for rule in rules():
        if "alert" in rule:
            path = ROOT / rule["annotations"]["runbook_url"]
            assert path.is_file(), rule["alert"]
            index = (ROOT / "docs/runbooks/README.md").read_text()
            assert rule["alert"] in index and path.name in index


def test_runbook_commands_exist() -> None:
    """Every `make …` in a runbook is a real target, every relative link a real file."""
    targets = set(re.findall(r"^([a-z][\w-]*):", (ROOT / "Makefile").read_text(), re.M))
    drills = re.search(r"^DRILLS = (.*)$", (ROOT / "Makefile").read_text(), re.M)
    assert drills is not None
    targets |= {f"drill-{name}" for name in drills[1].split()}
    for path in (ROOT / "docs/runbooks").glob("*.md"):
        text = path.read_text()
        for target in re.findall(r"(?:^|`)make ([a-z][a-z-]*[a-z])", text, re.M):
            assert target in targets, f"{path.name}: make {target}"
        for link in re.findall(r"\]\(([\w./-]+\.md)\)", text):
            assert (path.parent / link).is_file(), f"{path.name}: {link}"
