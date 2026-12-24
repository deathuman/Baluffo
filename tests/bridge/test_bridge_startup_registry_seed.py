"""Bridge startup against fresh and JSON-export-only data directories."""

from __future__ import annotations

import contextlib
import gzip
import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _get_json(url: str, *, timeout: float = 5.0) -> tuple[int, dict[str, Any]]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return int(response.status), json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        return int(exc.code), json.loads(body)


def _wait_for_health(base_url: str, process: subprocess.Popen[bytes]) -> None:
    deadline = time.monotonic() + 15.0
    last_error = ""
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f"bridge exited early with code {process.returncode}")
        try:
            status, _payload = _get_json(f"{base_url}/ops/health", timeout=1.0)
            if status == 200:
                return
            last_error = f"status {status}"
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            last_error = str(exc)
        time.sleep(0.1)
    raise AssertionError(f"bridge did not become ready: {last_error}")


@contextlib.contextmanager
def _running_bridge(data_dir: Path, log_dir: Path) -> Iterator[str]:
    port = _free_port()
    stdout_path = log_dir / "bridge-stdout.log"
    stderr_path = log_dir / "bridge-stderr.log"
    env = dict(os.environ)
    env["BALUFFO_DISCOVERY_HOMEPAGE_ANALYSIS_CHILD"] = "0"
    env.pop("BALUFFO_DATA_DIR", None)
    with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr:
        process = subprocess.Popen(
            [
                sys.executable,
                "src/admin_bridge.py",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--data-dir",
                str(data_dir),
            ],
            cwd=ROOT,
            env=env,
            stdout=stdout,
            stderr=stderr,
        )
        base_url = f"http://127.0.0.1:{port}"
        try:
            try:
                _wait_for_health(base_url, process)
            except BaseException as exc:
                logs = []
                for name, path in (("stdout", stdout_path), ("stderr", stderr_path)):
                    if path.is_file():
                        logs.append(
                            f"--- {name} ---\n{path.read_text(encoding='utf-8', errors='replace')}"
                        )
                raise AssertionError(f"bridge startup failed: {exc}\n" + "\n".join(logs)) from exc
            yield base_url
        finally:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)


def test_bridge_starts_on_fresh_empty_data_dir(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    log_dir = tmp_path / "logs"
    log_dir.mkdir()

    with _running_bridge(data_dir, log_dir) as base_url:
        status, payload = _get_json(f"{base_url}/registry/summary")

    assert status == 200
    assert payload["ok"] is True
    summary = payload["summary"]
    assert summary["authorityMode"] == "sqlite"
    assert summary["activeCount"] > 0
    assert summary["pendingCount"] == 0
    assert summary["rejectedCount"] == 0
    assert summary["summaryStatus"] == "ready"
    assert (data_dir / "baluffo-runtime.db").exists()


def test_bridge_starts_on_json_export_without_sqlite_file(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    log_dir = tmp_path / "logs"
    log_dir.mkdir()
    (data_dir / "source-registry-active.json").write_text(
        json.dumps(
            [
                {
                    "id": "greenhouse:slug:seed-studio",
                    "name": "Seed Studio",
                    "adapter": "greenhouse",
                    "slug": "seed-studio",
                    "registryState": "active",
                }
            ]
        ),
        encoding="utf-8",
    )
    (data_dir / "source-registry-pending.json").write_text(
        json.dumps(
            [
                {
                    "id": "greenhouse:slug:pending-studio",
                    "name": "Pending Studio",
                    "adapter": "greenhouse",
                    "slug": "pending-studio",
                    "registryState": "pending",
                }
            ]
        ),
        encoding="utf-8",
    )
    (data_dir / "source-registry-rejected.json").write_text("[]", encoding="utf-8")
    (data_dir / "source-registry-tombstones.json").write_text(
        json.dumps(
            {
                "greenhouse:slug:deleted-studio": {
                    "sourceId": "greenhouse:slug:deleted-studio",
                    "reason": "registry_delete",
                    "deletedAt": "2026-12-20T10:00:00Z",
                    "deletedBy": "registry_manual_delete",
                }
            }
        ),
        encoding="utf-8",
    )
    assert not (data_dir / "baluffo-runtime.db").exists()

    with _running_bridge(data_dir, log_dir) as base_url:
        status, payload = _get_json(f"{base_url}/registry/summary")

    assert status == 200
    assert payload["ok"] is True
    summary = payload["summary"]
    assert summary["authorityMode"] == "sqlite"
    assert summary["activeCount"] == 1
    assert summary["pendingCount"] == 1
    assert summary["rejectedCount"] == 0
    assert summary["tombstoneCount"] == 1
    assert summary["summaryStatus"] == "ready"
    assert (data_dir / "baluffo-runtime.db").exists()
    active_export = data_dir / "source-registry-active.json.gz"
    assert active_export.is_file()
    exported_active = json.loads(gzip.decompress(active_export.read_bytes()).decode("utf-8"))
    assert exported_active[0]["id"] == "greenhouse:slug:seed-studio"
