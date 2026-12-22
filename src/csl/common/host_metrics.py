"""Free disk space of the laptop and free memory of the Docker VM, for Prometheus.

The laptop's disk filling up broke Docker's disk three times on 2026-12-22, and no container
reports it: inside the VM there are always 400 GB free. A bind mount does show the host's disk.
node_exporter was tried first and reported 4.8 TB instead of 18 GB: it multiplies the block count
by f_bsize, which is 1 MiB on Docker Desktop's file sharing, while the blocks are 4 KiB
(f_frsize). ADR 0013.

CLI: python -m csl.common.host_metrics --path /host/disk --port 8002
"""

from __future__ import annotations

import argparse
import shutil
import threading
from collections.abc import Callable
from pathlib import Path

from prometheus_client import CollectorRegistry, Gauge, start_http_server

MEMINFO = Path("/proc/meminfo")


def meminfo_bytes(text: str, field: str) -> int:
    """`MemAvailable:  2301920 kB` → bytes. In a container this file describes the whole VM."""
    for line in text.splitlines():
        if line.startswith(f"{field}:"):
            return int(line.split()[1]) * 1024
    raise ValueError(f"{field} is not in meminfo")


def build_registry(path: str, meminfo: Path = MEMINFO) -> CollectorRegistry:
    """Gauges that read their value when Prometheus asks, so there is no loop to keep alive."""
    registry = CollectorRegistry()

    def gauge(name: str, text: str, read: Callable[[], float]) -> None:
        Gauge(name, text, registry=registry).set_function(read)

    gauge("host_disk_free_bytes", "Free space", lambda: shutil.disk_usage(path).free)
    gauge("host_disk_size_bytes", "Disk size", lambda: shutil.disk_usage(path).total)
    gauge(
        "docker_vm_memory_available_bytes",
        "MemAvailable of the Docker VM",
        lambda: meminfo_bytes(meminfo.read_text(), "MemAvailable"),
    )
    gauge(
        "docker_vm_memory_total_bytes",
        "MemTotal of the Docker VM",
        lambda: meminfo_bytes(meminfo.read_text(), "MemTotal"),
    )
    return registry


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--path", default="/host/disk")
    parser.add_argument("--port", type=int, default=8002)
    args = parser.parse_args()
    start_http_server(args.port, registry=build_registry(args.path))
    threading.Event().wait()


if __name__ == "__main__":
    main()
