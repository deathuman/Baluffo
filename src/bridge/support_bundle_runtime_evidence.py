"""Bounded cgroup and process evidence for the support bundle.

The support bundle is often the only way to inspect a container run without host
access. This leaf adds a small, read-only snapshot of the pressure signals that
distinguish an OOM kill from a stalled process:

* cgroup memory limit/current/peak, events, swap, selected ``memory.stat`` keys,
  CPU quota/statistics, and PID counts;
* the bridge process's RSS/HWM/PSS, thread count, open-file count/limit, and
  cgroup membership;
* host memory, ``/proc/pressure/memory``, load average, uptime, and ``/dev/shm``.

Every read is bounded and best-effort. Missing or unreadable evidence returns
``available: false`` with a reason instead of failing the bundle.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.jobs.browser_death_forensics import capture_cgroup_memory, capture_shm

SCHEMA_VERSION = 1
MAX_CGROUP_PATH_CHARS = 512
MAX_PROCESS_TEXT_CHARS = 128
MAX_PROC_READ_BYTES = 64 * 1024
MAX_FD_SCAN = 4096

_CGROUP_EVENT_KEYS = (
    "low",
    "high",
    "max",
    "oom",
    "oom_kill",
    "failcnt",
    "oom_kill_disable",
    "under_oom",
)
_MEMORY_STAT_KEYS = (
    "anon",
    "file",
    "shmem",
    "slab",
    "kernel",
    "active_anon",
    "inactive_anon",
    "active_file",
    "inactive_file",
    "rss",
    "cache",
)
_CPU_STAT_KEYS = (
    "usage_usec",
    "user_usec",
    "system_usec",
    "nr_periods",
    "nr_throttled",
    "throttled_usec",
)
_MEMINFO_KEYS = (
    "MemTotal",
    "MemFree",
    "MemAvailable",
    "SwapTotal",
    "SwapFree",
    "Dirty",
    "Writeback",
)
_PROCESS_STATUS_BYTES_KEYS = (
    "VmPeak",
    "VmSize",
    "VmRSS",
    "VmHWM",
    "RssAnon",
    "RssFile",
    "RssShmem",
)
_SMAPS_KEYS = (
    "Rss",
    "Pss",
    "Private_Clean",
    "Private_Dirty",
    "Swap",
)


def _read_text(path: Path, *, max_bytes: int = MAX_PROC_READ_BYTES) -> str | None:
    try:
        with path.open("rb") as handle:
            return handle.read(max(1, int(max_bytes))).decode("utf-8", errors="replace")
    except OSError:
        return None


def _parse_positive_int(raw: Any) -> int | None:
    text = str(raw).strip() if raw is not None else ""
    if not text:
        return None
    first = text.split()[0]
    if first == "max":
        return None
    try:
        return max(0, int(first))
    except (TypeError, ValueError, OverflowError):
        return None


def _read_int(path: Path, *, max_bytes: int = 64) -> int | None:
    return _parse_positive_int(_read_text(path, max_bytes=max_bytes))


def _read_text_value(path: Path, *, max_chars: int = 64) -> str:
    return (_read_text(path, max_bytes=max_chars * 4) or "").strip()[:max_chars]


def _read_key_values(path: Path, keys: tuple[str, ...]) -> dict[str, int]:
    raw = _read_text(path)
    if raw is None:
        return {}
    result: dict[str, int] = {}
    for line in raw.splitlines():
        key, separator, value = line.partition(" ")
        key = key.strip().rstrip(":")
        if not separator or key not in keys:
            continue
        parsed = _parse_positive_int(value)
        if parsed is not None:
            result[key] = parsed
        if len(result) >= len(keys):
            break
    return result


def _read_status(path: Path) -> dict[str, Any] | None:
    raw = _read_text(path)
    if raw is None:
        return None
    result: dict[str, Any] = {}
    for line in raw.splitlines():
        key, separator, value = line.partition(":")
        if not separator:
            continue
        clean_value = value.strip()
        if key in {"Name", "State"}:
            result[key] = clean_value[:MAX_PROCESS_TEXT_CHARS]
            continue
        if key in {"Pid", "PPid", "Threads"}:
            parsed = _parse_positive_int(clean_value)
            if parsed is not None:
                result[key] = parsed
            continue
        if key in _PROCESS_STATUS_BYTES_KEYS:
            fields = clean_value.split()
            parsed = _parse_positive_int(fields[0]) if fields else None
            if parsed is not None:
                result[key] = parsed * 1024
    return result


def _read_smaps(path: Path) -> dict[str, int]:
    values = _read_key_values(path, _SMAPS_KEYS)
    return {key: value * 1024 for key, value in values.items()}


def _read_max_open_files(path: Path) -> int | None:
    raw = _read_text(path)
    if raw is None:
        return None
    for line in raw.splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[:3] != ["Max", "open", "files"]:
            continue
        return _parse_positive_int(fields[3])
    return None


def _count_open_fds(proc_dir: Path) -> int | None:
    fd_dir = proc_dir / "fd"
    try:
        with os.scandir(fd_dir) as entries:
            count = 0
            for _entry in entries:
                count += 1
                if count >= MAX_FD_SCAN:
                    break
            return count
    except OSError:
        return None


def _capture_process(proc_dir: Path) -> dict[str, Any]:
    status = _read_status(proc_dir / "status")
    if status is None:
        return {
            "available": False,
            "reason": "process_status_unavailable",
        }
    smaps = _read_smaps(proc_dir / "smaps_rollup")
    cgroup = _read_text_value(proc_dir / "cgroup", max_chars=MAX_CGROUP_PATH_CHARS)
    return {
        "available": True,
        "reason": "",
        "pid": status.get("Pid"),
        "ppid": status.get("PPid"),
        "name": status.get("Name", ""),
        "state": status.get("State", ""),
        "threads": status.get("Threads"),
        "vmPeakBytes": status.get("VmPeak"),
        "vmSizeBytes": status.get("VmSize"),
        "rssBytes": status.get("VmRSS"),
        "hwmBytes": status.get("VmHWM"),
        "rssAnonBytes": status.get("RssAnon"),
        "rssFileBytes": status.get("RssFile"),
        "rssShmemBytes": status.get("RssShmem"),
        "pssBytes": smaps.get("Pss"),
        "privateCleanBytes": smaps.get("Private_Clean"),
        "privateDirtyBytes": smaps.get("Private_Dirty"),
        "swapBytes": smaps.get("Swap"),
        "openFds": _count_open_fds(proc_dir),
        "maxFds": _read_max_open_files(proc_dir / "limits"),
        "cgroup": cgroup,
    }


def _capture_memory_info(path: Path) -> dict[str, Any]:
    values = _read_key_values(path, _MEMINFO_KEYS)
    if not values:
        return {
            "available": False,
            "reason": "proc_meminfo_unavailable",
        }
    return {
        "available": True,
        "reason": "",
        "memTotalBytes": values.get("MemTotal", 0) * 1024 if "MemTotal" in values else None,
        "memFreeBytes": values.get("MemFree", 0) * 1024 if "MemFree" in values else None,
        "memAvailableBytes": (
            values.get("MemAvailable", 0) * 1024 if "MemAvailable" in values else None
        ),
        "swapTotalBytes": values.get("SwapTotal", 0) * 1024 if "SwapTotal" in values else None,
        "swapFreeBytes": values.get("SwapFree", 0) * 1024 if "SwapFree" in values else None,
        "dirtyBytes": values.get("Dirty", 0) * 1024 if "Dirty" in values else None,
        "writebackBytes": (values.get("Writeback", 0) * 1024 if "Writeback" in values else None),
    }


def _capture_pressure(path: Path) -> dict[str, Any]:
    raw = _read_text(path)
    if raw is None:
        return {
            "available": False,
            "reason": "proc_pressure_memory_unavailable",
            "some": {},
            "full": {},
        }
    result: dict[str, Any] = {"available": True, "reason": "", "some": {}, "full": {}}
    for line in raw.splitlines():
        kind, separator, values = line.partition(" ")
        if not separator or kind not in {"some", "full"}:
            continue
        parsed: dict[str, float | int] = {}
        for part in values.split():
            key, equals, value = part.partition("=")
            if not equals or key not in {"avg10", "avg60", "avg300", "total"}:
                continue
            try:
                parsed[key] = float(value) if key.startswith("avg") else int(value)
            except (TypeError, ValueError, OverflowError):
                continue
        result[kind] = parsed
    return result


def _capture_load_average(path: Path) -> list[float] | None:
    raw = _read_text(path, max_bytes=256)
    if raw is None:
        return None
    fields = raw.split()
    if len(fields) < 3:
        return None
    try:
        return [float(fields[0]), float(fields[1]), float(fields[2])]
    except (TypeError, ValueError, OverflowError):
        return None


def _capture_uptime(path: Path) -> float | None:
    raw = _read_text(path, max_bytes=128)
    if raw is None:
        return None
    try:
        return float(raw.split()[0])
    except (IndexError, TypeError, ValueError, OverflowError):
        return None


def _capture_system(proc_root: Path, shm_path: str | Path) -> dict[str, Any]:
    return {
        "cpuCount": os.cpu_count(),
        "memory": _capture_memory_info(proc_root / "meminfo"),
        "pressure": _capture_pressure(proc_root / "pressure" / "memory"),
        "loadAverage": _capture_load_average(proc_root / "loadavg"),
        "uptimeSeconds": _capture_uptime(proc_root / "uptime"),
        "shm": capture_shm(shm_path),
    }


def _bounded_cgroup_events(value: Any) -> dict[str, int]:
    src = value if isinstance(value, dict) else {}
    result: dict[str, int] = {}
    for key in _CGROUP_EVENT_KEYS:
        parsed = _parse_positive_int(src.get(key))
        if parsed is not None:
            result[key] = parsed
    return result


def _capture_cgroup_extras(cgroup: dict[str, Any]) -> dict[str, Any]:
    extras: dict[str, Any] = {
        "memoryStat": {},
        "memorySwapCurrentBytes": None,
        "memorySwapMax": "",
        "pidsCurrent": None,
        "pidsMax": "",
        "cpuMax": "",
        "cpuStat": {},
        "extrasReason": "",
    }
    if str(cgroup.get("version") or "") != "v2" or not bool(cgroup.get("available")):
        extras["extrasReason"] = "cgroup_v2_required"
        return extras
    path_text = str(cgroup.get("path") or "").strip()
    if not path_text:
        extras["extrasReason"] = "cgroup_path_unavailable"
        return extras
    path = Path(path_text)
    extras["memoryStat"] = _read_key_values(path / "memory.stat", _MEMORY_STAT_KEYS)
    extras["memorySwapCurrentBytes"] = _read_int(path / "memory.swap.current")
    extras["memorySwapMax"] = _read_text_value(path / "memory.swap.max", max_chars=32)
    extras["pidsCurrent"] = _read_int(path / "pids.current")
    extras["pidsMax"] = _read_text_value(path / "pids.max", max_chars=32)
    extras["cpuMax"] = _read_text_value(path / "cpu.max", max_chars=64)
    extras["cpuStat"] = _read_key_values(path / "cpu.stat", _CPU_STAT_KEYS)
    return extras


def capture_runtime_evidence(
    *,
    proc_cgroup_path: str | Path = "/proc/self/cgroup",
    cgroup_root: str | Path = "/sys/fs/cgroup",
    proc_root: str | Path = "/proc",
    shm_path: str | Path = "/dev/shm",
) -> dict[str, Any]:
    """Return one bounded cgroup/process snapshot for a support bundle."""
    cgroup = capture_cgroup_memory(
        proc_cgroup_path=proc_cgroup_path,
        cgroup_root=cgroup_root,
    )
    cgroup["events"] = _bounded_cgroup_events(cgroup.get("events"))
    cgroup.update(_capture_cgroup_extras(cgroup))
    proc_path = Path(proc_root)
    return {
        "schemaVersion": SCHEMA_VERSION,
        "capturedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "cgroup": cgroup,
        "process": _capture_process(proc_path / "self"),
        "system": _capture_system(proc_path, shm_path),
    }


__all__ = ["capture_runtime_evidence"]
