"""Record the README pictures from the running dashboards: two screenshots and one GIF.

A headless Chrome takes a picture of each dashboard once per second, ffmpeg joins them. That needs
no screen recorder and gives the same picture size on every machine. The GIF plays faster than
real time, because Spark's panels change only every 10-30 s; the README says so under it.

CLI: make record-demo   (needs `make up`, Google Chrome and ffmpeg)
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

IMAGES = Path(__file__).resolve().parents[1] / "docs" / "images"
# (file name, dashboard path, share of the frames)
DASHBOARDS = [
    ("market_live", "/d/market-live?kiosk&from=now-30m&to=now&refresh=5s", 0.6),
    ("pipeline_health", "/d/pipeline-health?kiosk&from=now-30m&to=now&refresh=5s", 0.4),
]
MAX_MB = 8


def open_dashboard(page: Page, url: str, settle_s: float) -> None:
    page.goto(url, wait_until="domcontentloaded")
    # Panels load one by one and Grafana keeps polling, so "network idle" never comes.
    time.sleep(settle_s)


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--base", default="http://localhost:3001")
    parser.add_argument("--frames", type=int, default=100, help="pictures, one per second")
    parser.add_argument("--fps", type=int, default=5, help="pictures per second in the GIF")
    parser.add_argument("--settle", type=float, default=15, help="seconds to let panels load")
    parser.add_argument("--out", type=Path, default=IMAGES)
    args = parser.parse_args()

    with tempfile.TemporaryDirectory() as tmp, sync_playwright() as pw:
        browser = pw.chromium.launch(channel="chrome")
        page = browser.new_page(viewport={"width": 1600, "height": 1000}, color_scheme="dark")
        n = 0
        for name, path, share in DASHBOARDS:
            open_dashboard(page, args.base + path, args.settle)
            for _ in range(round(args.frames * share)):
                started = time.monotonic()
                page.screenshot(path=f"{tmp}/{n:04}.png")
                n += 1
                time.sleep(max(0.0, 1 - (time.monotonic() - started)))
            # The still picture is taller, to show every panel.
            page.set_viewport_size({"width": 1600, "height": 1500})
            time.sleep(args.settle / 3)
            page.screenshot(path=args.out / f"{name}.png")
            page.set_viewport_size({"width": 1600, "height": 1000})
        browser.close()
        gif = args.out / "demo.gif"
        # One palette for all frames and only changed rectangles: small, and no flicker.
        filters = (
            "scale=1000:-1:flags=lanczos,split[a][b];[a]palettegen=max_colors=96:stats_mode=full[p];"
            "[b][p]paletteuse=dither=none:diff_mode=rectangle"
        )
        source = ["-framerate", str(args.fps), "-i", f"{tmp}/%04d.png"]
        subprocess.run(
            ["ffmpeg", "-y", "-loglevel", "error", *source, "-vf", filters, str(gif)], check=True
        )
    size = gif.stat().st_size / 1e6
    print(f"{gif}: {n} frames, {n / args.fps:.0f} s, {args.fps}x real time, {size:.1f} MB")
    return 0 if size < MAX_MB else 1


if __name__ == "__main__":
    sys.exit(main())
