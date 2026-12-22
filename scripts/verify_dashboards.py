"""Run the query of every dashboard panel through Grafana and fail on an error or an empty result.

A broken panel shows "No data" and nobody notices: a renamed metric or column breaks no other
test. Panels that may be empty (no alerts, no batch run yet) say so in `noValue` and only
have to run without an error.

CLI: make verify-dashboards   (needs the stack: make up)
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

DASHBOARDS = Path("compose/grafana/dashboards")


def query(base: str, target: dict[str, Any], symbol: str) -> tuple[int, str]:
    """Rows returned and the error text. Grafana replaces ${symbol} in the browser, so the
    script does it here; $__timeFilter is replaced by the server."""
    text = json.dumps(target).replace("${symbol}", symbol)
    body = {
        "from": "now-1h",
        "to": "now",
        "queries": [{**json.loads(text), "intervalMs": 15000, "maxDataPoints": 500}],
    }
    request = urllib.request.Request(
        f"{base}/api/ds/query",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            payload = json.load(response)
    except urllib.error.HTTPError as exc:
        payload = json.loads(exc.read() or b"{}")
    result = payload.get("results", {}).get(target["refId"])
    if result is None:
        return 0, str(payload)[:300]
    rows = 0
    for frame in result.get("frames", []):
        values = frame["data"]["values"]
        rows += len(values[0]) if values else 0
    return rows, result.get("error", "")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://localhost:3001")
    parser.add_argument("--symbol", default="BTCUSDT")
    args = parser.parse_args()
    failed = checked = 0
    for path in sorted(DASHBOARDS.glob("*.json")):
        dashboard = json.loads(path.read_text())
        for panel in dashboard["panels"]:
            may_be_empty = "noValue" in panel.get("fieldConfig", {}).get("defaults", {})
            for target in panel.get("targets", []):
                rows, error = query(args.url, target, args.symbol)
                checked += 1
                bad = bool(error) or (rows == 0 and not may_be_empty)
                failed += bad
                status = "FAIL" if bad else "ok" if rows else "empty"
                print(
                    f"{status:<6}{dashboard['title']:<17}{panel['title'][:48]:<50}"
                    f"{target['refId']:<3}{rows:>6} rows  {error[:160]}"
                )
    print(f"{checked - failed}/{checked} queries passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
