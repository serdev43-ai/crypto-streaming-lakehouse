from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from csl.common.host_metrics import build_registry, meminfo_bytes

# First lines of /proc/meminfo in the Docker VM, 2026-12-22.
MEMINFO = "MemTotal:        8024876 kB\nMemFree:          301112 kB\nMemAvailable:    2178628 kB\n"


def test_disk_is_what_the_operating_system_reports(tmp_path: Path) -> None:
    meminfo = tmp_path / "meminfo"
    meminfo.write_text(MEMINFO)
    registry = build_registry(str(tmp_path), meminfo)
    free = registry.get_sample_value("host_disk_free_bytes")
    assert free == pytest.approx(shutil.disk_usage(tmp_path).free, rel=0.05)
    assert registry.get_sample_value("docker_vm_memory_available_bytes") == 2178628 * 1024
    assert registry.get_sample_value("docker_vm_memory_total_bytes") == 8024876 * 1024


def test_an_unknown_meminfo_field_is_an_error() -> None:
    with pytest.raises(ValueError, match="SwapFree"):
        meminfo_bytes(MEMINFO, "SwapFree")
