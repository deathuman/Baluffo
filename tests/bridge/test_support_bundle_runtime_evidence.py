from __future__ import annotations

from pathlib import Path

from src.bridge.support_bundle_runtime_evidence import capture_runtime_evidence


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _fake_cgroup(tmp_path: Path) -> tuple[Path, Path]:
    proc_root = tmp_path / "proc"
    cgroup_root = tmp_path / "cgroup"
    _write(proc_root / "self" / "cgroup", "0::/docker/runtime-test\n")
    cgroup = cgroup_root / "docker" / "runtime-test"
    _write(cgroup / "memory.max", "2684354560\n")
    _write(cgroup / "memory.current", "1900000000\n")
    _write(cgroup / "memory.peak", "2500000000\n")
    _write(cgroup / "memory.events", "low 0\nhigh 1\nmax 2\noom 3\noom_kill 4\n")
    _write(cgroup / "memory.swap.current", "120000000\n")
    _write(cgroup / "memory.swap.max", "max\n")
    _write(
        cgroup / "memory.stat",
        "anon 100\nfile 200\nshmem 300\nunexpected 999\n",
    )
    _write(cgroup / "pids.current", "17\n")
    _write(cgroup / "pids.max", "512\n")
    _write(cgroup / "cpu.max", "50000 100000\n")
    _write(
        cgroup / "cpu.stat",
        "usage_usec 123\nuser_usec 100\nsystem_usec 23\nnr_periods 5\n"
        "nr_throttled 1\nthrottled_usec 2\nunexpected 9\n",
    )
    return proc_root, cgroup_root


def _fake_process(proc_root: Path) -> None:
    _write(
        proc_root / "self" / "status",
        "Name:\tbaluffo-bridge\n"
        "State:\tS (sleeping)\n"
        "Pid:\t123\n"
        "PPid:\t1\n"
        "Threads:\t42\n"
        "VmPeak:\t 2048000 kB\n"
        "VmSize:\t 1024000 kB\n"
        "VmRSS:\t 512000 kB\n"
        "VmHWM:\t 768000 kB\n"
        "RssAnon:\t 256000 kB\n"
        "RssFile:\t 255000 kB\n"
        "RssShmem:\t 1024 kB\n",
    )
    _write(
        proc_root / "self" / "smaps_rollup",
        "Rss: 512000 kB\nPss: 400000 kB\nPrivate_Clean: 100000 kB\n"
        "Private_Dirty: 200000 kB\nSwap: 1024 kB\n",
    )
    _write(
        proc_root / "self" / "limits",
        "Limit                     Soft Limit           Hard Limit           Units\n"
        "Max open files            1048576              1048576              files\n",
    )
    for fd in range(3):
        _write(proc_root / "self" / "fd" / str(fd), "")
    _write(
        proc_root / "meminfo",
        "MemTotal:        8388608 kB\nMemFree:          524288 kB\n"
        "MemAvailable:    4194304 kB\nSwapTotal:       2097152 kB\n"
        "SwapFree:        1048576 kB\nDirty:              1024 kB\n"
        "Writeback:           512 kB\n",
    )
    _write(
        proc_root / "pressure" / "memory",
        "some avg10=1.50 avg60=2.25 avg300=3.75 total=1234\n"
        "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    )
    _write(proc_root / "loadavg", "1.25 2.50 3.75 1/100 123\n")
    _write(proc_root / "uptime", "12345.67 456.78\n")


def test_runtime_evidence_reads_cgroup_and_process_limits(tmp_path: Path) -> None:
    proc_root, cgroup_root = _fake_cgroup(tmp_path)
    _fake_process(proc_root)

    evidence = capture_runtime_evidence(
        proc_cgroup_path=proc_root / "self" / "cgroup",
        cgroup_root=cgroup_root,
        proc_root=proc_root,
        shm_path=tmp_path / "missing-shm",
    )

    cgroup = evidence["cgroup"]
    assert cgroup["available"] is True
    assert cgroup["version"] == "v2"
    assert cgroup["memoryMaxBytes"] == 2_684_354_560
    assert cgroup["memoryCurrentBytes"] == 1_900_000_000
    assert cgroup["memoryPeakBytes"] == 2_500_000_000
    assert cgroup["events"] == {"low": 0, "high": 1, "max": 2, "oom": 3, "oom_kill": 4}
    assert cgroup["memoryStat"] == {"anon": 100, "file": 200, "shmem": 300}
    assert cgroup["memorySwapCurrentBytes"] == 120_000_000
    assert cgroup["memorySwapMax"] == "max"
    assert cgroup["pidsCurrent"] == 17
    assert cgroup["pidsMax"] == "512"
    assert cgroup["cpuMax"] == "50000 100000"
    assert cgroup["cpuStat"]["nr_throttled"] == 1
    assert "unexpected" not in cgroup["cpuStat"]

    process = evidence["process"]
    assert process["available"] is True
    assert process["pid"] == 123
    assert process["name"] == "baluffo-bridge"
    assert process["threads"] == 42
    assert process["rssBytes"] == 512_000 * 1024
    assert process["hwmBytes"] == 768_000 * 1024
    assert process["pssBytes"] == 400_000 * 1024
    assert process["swapBytes"] == 1024 * 1024
    assert process["openFds"] == 3
    assert process["maxFds"] == 1_048_576
    assert process["cgroup"] == "0::/docker/runtime-test"

    system = evidence["system"]
    assert system["cpuCount"] is not None
    assert system["memory"]["memTotalBytes"] == 8_388_608 * 1024
    assert system["pressure"]["some"]["avg10"] == 1.5
    assert system["pressure"]["some"]["total"] == 1234
    assert system["loadAverage"] == [1.25, 2.5, 3.75]
    assert system["uptimeSeconds"] == 12345.67
    assert system["shm"]["available"] is False


def test_runtime_evidence_degrades_without_proc_or_cgroup(tmp_path: Path) -> None:
    evidence = capture_runtime_evidence(
        proc_cgroup_path=tmp_path / "missing-cgroup",
        cgroup_root=tmp_path / "missing-root",
        proc_root=tmp_path / "missing-proc",
        shm_path=tmp_path / "missing-shm",
    )

    assert evidence["cgroup"]["available"] is False
    assert evidence["cgroup"]["reason"] == "proc_cgroup_unavailable"
    assert evidence["process"] == {
        "available": False,
        "reason": "process_status_unavailable",
    }
    assert evidence["system"]["memory"]["available"] is False
    assert evidence["system"]["pressure"]["available"] is False
    assert evidence["system"]["shm"]["available"] is False
