from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from src.bridge.routes.get_ops_diagnostics import handle_ops_diagnostic_routes
from src.bridge.support_bundle import collect_support_bundle


class _SupportBundleApi:
    app_version = "9.9.9"

    def __init__(self, tmp_path: Path, *, fail_reclaim: bool = False) -> None:
        self.FETCHER_LOG_PATH = tmp_path / "fetcher.log"
        self.runtime_config = SimpleNamespace(
            data_dir=tmp_path,
            desktop_mode=True,
            owner_mode="local",
            container_mode=False,
        )
        self.tmp_path = tmp_path
        self.fail_reclaim = fail_reclaim

    def get_storage_health_payload(self) -> dict[str, Any]:
        return {
            "ok": True,
            "storage": {
                "healthy": True,
                "installId": "install_abc12345",
                "dataDir": str(self.tmp_path),
                "tableSizes": [{"name": "jobs", "allocatedBytes": 1234}],
                "runtimeRetention": {"status": "idle"},
                "compaction": {"running": False},
                "owner_token": "storage-secret",
            },
        }

    def get_storage_reclaim_payload(
        self, *, refresh: bool = False, scope: str = "modal"
    ) -> dict[str, Any]:
        if self.fail_reclaim:
            raise OSError(
                "Authorization: Basic section-basic-secret\nOPENAI_API_KEY=section-openai-secret"
            )
        return {
            "ok": True,
            "storageReclaim": {
                "readOnly": True,
                "scope": scope,
                "verdict": {"verdict": "ok"},
                "status": "idle",
                "runId": "",
                "journal": {
                    "runId": "reclaim_1",
                    "mode": "reclaim",
                    "status": "complete",
                    "unexpectedDetail": "must not be copied",
                    "error": (
                        "Authorization: Basic journal-basic-secret\n"
                        "GITHUB_TOKEN=journal-github-secret\n"
                        "password: journal spaced secret"
                    ),
                },
            },
        }

    def get_current_task_state_summary_payload(self) -> dict[str, Any]:
        return {
            "ok": True,
            "active": {
                "runId": "fetch_1",
                "status": "running",
                "workItems": [{"url": "https://example.test/private"}],
            },
            "workItems": [{"url": "https://example.test/private"}],
        }


class _ByteHandler:
    def __init__(self) -> None:
        self.bytes_sent: list[dict[str, Any]] = []

    def send_bytes(self, body: bytes, **kwargs: Any) -> None:
        self.bytes_sent.append({"body": body, **kwargs})


def _read_zip(body: bytes) -> dict[str, bytes]:
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        return {name: archive.read(name) for name in archive.namelist()}


def test_support_bundle_has_redacted_sections(tmp_path: Path) -> None:
    api = _SupportBundleApi(tmp_path)
    (tmp_path / "admin-bridge-events.jsonl").write_text(
        json.dumps({"event": "task_started", "fields": {"owner_token": "event-secret"}}) + "\n",
        encoding="utf-8",
    )
    (tmp_path / "fetcher.log").write_text(
        "\n".join(f"line {index}" for index in range(5_000))
        + "\nAuthorization: Basic log-basic-secret\n"
        + "GITHUB_TOKEN=log-github-secret\n"
        + "password: log spaced secret\n",
        encoding="utf-8",
    )

    body, filename = collect_support_bundle(api)
    entries = _read_zip(body)

    assert list(entries) == [
        "metadata.json",
        "storage-health.json",
        "maintenance.json",
        "task-state.json",
        "diagnostics/runtime-evidence.json",
        "diagnostics/bridge-events.jsonl",
        "logs/fetcher.log.tail.txt",
    ]
    metadata = json.loads(entries["metadata.json"])
    assert metadata["kind"] == "baluffo.support-bundle"
    assert metadata["appVersion"] == "9.9.9"
    assert metadata["installId"] == "install_abc12345"
    assert metadata["dataDir"] == str(tmp_path.resolve())
    assert metadata["sectionErrors"] == {}

    storage = json.loads(entries["storage-health.json"])
    assert storage["storage"]["tableSizes"] == [{"name": "jobs", "allocatedBytes": 1234}]
    assert storage["storage"]["owner_token"] == "[redacted]"

    maintenance = json.loads(entries["maintenance.json"])
    assert maintenance["runtimeRetention"] == {"status": "idle"}
    assert maintenance["reclaim"]["journal"]["runId"] == "reclaim_1"
    assert "unexpectedDetail" not in maintenance["reclaim"]["journal"]
    maintenance_json = json.dumps(maintenance)
    assert "journal-basic-secret" not in maintenance_json
    assert "journal-github-secret" not in maintenance_json
    assert "journal spaced secret" not in maintenance_json

    task_state = json.loads(entries["task-state.json"])
    assert "workItems" not in task_state
    assert "workItems" not in task_state["active"]

    runtime_evidence = json.loads(entries["diagnostics/runtime-evidence.json"])
    assert runtime_evidence["schemaVersion"] == 1
    assert "cgroup" in runtime_evidence
    assert "process" in runtime_evidence

    events = entries["diagnostics/bridge-events.jsonl"].decode("utf-8")
    assert "event-secret" not in events
    assert "[redacted]" in events

    log_tail = entries["logs/fetcher.log.tail.txt"].decode("utf-8")
    assert "log-basic-secret" not in log_tail
    assert "log-github-secret" not in log_tail
    assert "log spaced secret" not in log_tail
    assert len(log_tail.encode("utf-8")) <= 64 * 1024

    assert filename.startswith("baluffo-support-abc12345-")
    assert filename.endswith(".zip")


def test_support_bundle_keeps_a_zip_when_one_section_fails(tmp_path: Path) -> None:
    body, _filename = collect_support_bundle(_SupportBundleApi(tmp_path, fail_reclaim=True))
    entries = _read_zip(body)
    metadata = json.loads(entries["metadata.json"])
    maintenance = json.loads(entries["maintenance.json"])

    assert "OSError" in metadata["sectionErrors"]["storageReclaim"]
    section_errors_json = json.dumps(metadata)
    assert "section-basic-secret" not in section_errors_json
    assert "section-openai-secret" not in section_errors_json
    assert maintenance["reclaim"]["journal"] == {}


def test_support_bundle_route_sends_an_attachment(tmp_path: Path) -> None:
    handler = cast(Any, _ByteHandler())
    api = _SupportBundleApi(tmp_path)

    handled = handle_ops_diagnostic_routes(
        handler,
        api=cast(Any, api),
        path="/ops/support-bundle",
        query={},
    )

    assert handled is True
    assert len(handler.bytes_sent) == 1
    sent = handler.bytes_sent[0]
    assert sent["content_type"] == "application/zip"
    assert sent["disposition"] == "attachment"
    assert sent["filename"].endswith(".zip")
    assert zipfile.is_zipfile(io.BytesIO(sent["body"]))
