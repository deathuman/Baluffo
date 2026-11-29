"""Redacted one-click support snapshot for Admin.

AI boundary owns: bounded support-bundle collection and zip assembly.
AI boundary implement in: this file for bundle sections and limits; route ownership stays in
get_ops_diagnostics.py.
AI boundary search before contracts: support bundle callers, diagnostic redaction, and log helpers.
AI boundary verify: focused support bundle tests plus route and frontend controller tests.
"""

from __future__ import annotations

import io
import json
import platform
import sys
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from src.bridge.container_mode import is_container_runtime
from src.bridge.diagnostic_events import read_bridge_events, redact_payload, redact_text
from src.bridge.routes.route_payload_helpers import log_chunk_payload_from_path
from src.bridge.storage_health import install_id
from src.bridge.support_bundle_runtime_evidence import capture_runtime_evidence
from src.build_info import read_build_info
from src.shared.coerce import as_dict as _as_dict
from src.shared.coerce import as_text as _text

SCHEMA_VERSION = 1
KIND = "baluffo.support-bundle"
EVENT_LIMIT = 200
LOG_TAIL_BYTES = 64 * 1024
REDUCED_LOG_TAIL_BYTES = 16 * 1024
MAX_INPUT_BYTES = 1024 * 1024

_SECTION_ERRORS = (AttributeError, KeyError, OSError, RuntimeError, TypeError, ValueError)
_JOURNAL_FIELDS = (
    "schemaVersion",
    "runId",
    "rebuildRunId",
    "mode",
    "status",
    "phase",
    "startedAt",
    "finishedAt",
    "auto",
    "triggerOverride",
    "expectedBackupBytes",
    "measuredStagingBytes",
    "measuredStagingAt",
    "lastRehearsalGateAdequate",
    "autoArm",
    "result",
    "space",
    "error",
    "operatorError",
)


class SupportBundleApi(Protocol):
    FETCHER_LOG_PATH: Path
    app_version: str
    runtime_config: Any

    def get_storage_health_payload(self) -> dict[str, Any]: ...

    def get_storage_reclaim_payload(
        self, *, refresh: bool = False, scope: str = "modal"
    ) -> dict[str, Any]: ...

    def get_current_task_state_summary_payload(self) -> dict[str, Any]: ...


def _json_bytes(value: Any) -> bytes:
    return (
        json.dumps(
            redact_payload(value),
            ensure_ascii=False,
            indent=2,
            default=str,
        )
        + "\n"
    ).encode("utf-8")


def _capture(
    errors: dict[str, str],
    name: str,
    func: Any,
    default: Any,
) -> Any:
    try:
        return func()
    except _SECTION_ERRORS as exc:
        errors[name] = redact_text(f"{type(exc).__name__}: {exc}")
        return default


def _bundle_data_dir(api: SupportBundleApi, storage_payload: dict[str, Any]) -> Path:
    storage = _as_dict(storage_payload.get("storage"))
    configured = _text(storage.get("dataDir") or "")
    path = Path(configured) if configured else Path(api.FETCHER_LOG_PATH).parent
    try:
        return path.resolve()
    except (OSError, RuntimeError):
        return Path(".")


def _project_journal(value: Any) -> dict[str, Any]:
    journal = _as_dict(value)
    if not journal:
        return {}
    projected = {key: journal[key] for key in _JOURNAL_FIELDS if key in journal}
    for key in ("error", "operatorError"):
        if isinstance(projected.get(key), str):
            projected[key] = redact_text(projected[key])
    return projected


def _maintenance_section(
    storage_payload: dict[str, Any],
    reclaim_payload: dict[str, Any],
) -> dict[str, Any]:
    storage = _as_dict(storage_payload.get("storage"))
    reclaim = _as_dict(reclaim_payload.get("storageReclaim"))
    return {
        "runtimeRetention": storage.get("runtimeRetention"),
        "compaction": storage.get("compaction") or storage_payload.get("compaction"),
        "reclaim": {
            key: reclaim.get(key)
            for key in (
                "readOnly",
                "scope",
                "verdict",
                "verdictCached",
                "verdictAgeMs",
                "status",
                "phase",
                "runId",
                "rebuildRunId",
                "mode",
                "startedAt",
                "finishedAt",
                "space",
                "hold",
                "journalPresent",
            )
            if key in reclaim
        }
        | {"journal": _project_journal(reclaim.get("journal"))},
    }


def _task_state_section(payload: dict[str, Any]) -> dict[str, Any]:
    task_state = _as_dict(payload)
    task_state.pop("workItems", None)
    for key in ("active", "tasks", "summary"):
        nested = task_state.get(key)
        if isinstance(nested, dict):
            nested.pop("workItems", None)
    return task_state


def _scrub_text_values(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return {key: _scrub_text_values(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_scrub_text_values(item) for item in value]
    return value


def _event_section(data_dir: Path) -> str:
    events_path = data_dir / "admin-bridge-events.jsonl"
    rows = read_bridge_events(events_path, limit=EVENT_LIMIT)
    return "".join(
        json.dumps(_scrub_text_values(redact_payload(row)), ensure_ascii=False) + "\n"
        for row in rows
    )


def _log_section(api: SupportBundleApi) -> str:
    payload, _status = log_chunk_payload_from_path(
        api.FETCHER_LOG_PATH,
        {"view": ["tail"], "limitChars": [str(LOG_TAIL_BYTES)]},
    )
    return redact_text(_text(_as_dict(payload).get("text") or ""))


def _shorten_log_tail(text: str) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= REDUCED_LOG_TAIL_BYTES:
        return text
    tail = raw[-REDUCED_LOG_TAIL_BYTES:].decode("utf-8", errors="replace")
    newline = tail.find("\n")
    return tail[newline + 1 :] if newline >= 0 else tail


def _runtime_mode(api: SupportBundleApi) -> str:
    runtime_config = getattr(api, "runtime_config", None)
    if is_container_runtime(api):
        return "container"
    if bool(getattr(runtime_config, "desktop_mode", False)):
        return "desktop"
    return "bridge"


def _owner_mode(api: SupportBundleApi) -> str:
    runtime_config = getattr(api, "runtime_config", None)
    return _text(getattr(runtime_config, "owner_mode", "") or "")


def _short_install_id(value: str) -> str:
    cleaned = "".join(character for character in value if character.isalnum())
    return cleaned[-8:] or "install"


def collect_support_bundle(api: SupportBundleApi) -> tuple[bytes, str]:
    generated = datetime.now(UTC)
    errors: dict[str, str] = {}
    truncated: list[str] = []

    storage_payload = _as_dict(
        _capture(errors, "storageHealth", api.get_storage_health_payload, {})
    )
    reclaim_payload = _as_dict(
        _capture(
            errors,
            "storageReclaim",
            lambda: api.get_storage_reclaim_payload(refresh=False, scope="inline"),
            {},
        )
    )
    task_state_payload = _as_dict(
        _capture(errors, "taskState", api.get_current_task_state_summary_payload, {})
    )
    runtime_evidence = _as_dict(_capture(errors, "runtimeEvidence", capture_runtime_evidence, {}))

    data_dir = _bundle_data_dir(api, storage_payload)
    storage = _as_dict(storage_payload.get("storage"))
    identity = _text(storage.get("installId") or "")
    if not identity:
        identity = _text(install_id(data_dir))

    events_text = _text(_capture(errors, "bridgeEvents", lambda: _event_section(data_dir), ""))
    log_text = _text(_capture(errors, "logTail", lambda: _log_section(api), ""))

    maintenance_payload = _maintenance_section(storage_payload, reclaim_payload)
    task_state_payload = _task_state_section(task_state_payload)

    metadata = {
        "kind": KIND,
        "schemaVersion": SCHEMA_VERSION,
        "generatedAt": generated.isoformat().replace("+00:00", "Z"),
        "appVersion": _text(getattr(api, "app_version", "") or ""),
        "build": read_build_info(),
        "installId": identity,
        "dataDir": str(data_dir),
        "runtimeMode": _runtime_mode(api),
        "ownerMode": _owner_mode(api),
        "platform": platform.platform(),
        "pythonVersion": sys.version.split()[0],
        "limits": {
            "eventRows": EVENT_LIMIT,
            "logTailBytes": LOG_TAIL_BYTES,
            "reducedLogTailBytes": REDUCED_LOG_TAIL_BYTES,
            "maxUncompressedInputBytes": MAX_INPUT_BYTES,
        },
        "truncated": truncated,
        "sectionErrors": errors,
    }

    entries = {
        "metadata.json": _json_bytes(metadata),
        "storage-health.json": _json_bytes(storage_payload),
        "maintenance.json": _json_bytes(maintenance_payload),
        "task-state.json": _json_bytes(task_state_payload),
        "diagnostics/runtime-evidence.json": _json_bytes(runtime_evidence),
        "diagnostics/bridge-events.jsonl": events_text.encode("utf-8"),
        "logs/fetcher.log.tail.txt": log_text.encode("utf-8"),
    }
    if sum(len(body) for body in entries.values()) > MAX_INPUT_BYTES:
        shortened = _shorten_log_tail(log_text)
        if shortened != log_text:
            truncated.append("logTail")
            log_text = shortened
            metadata["truncated"] = truncated
            entries["metadata.json"] = _json_bytes(metadata)
            entries["logs/fetcher.log.tail.txt"] = log_text.encode("utf-8")

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, body in entries.items():
            archive.writestr(name, body)
    filename = (
        f"baluffo-support-{_short_install_id(identity)}-{generated.strftime('%Y%m%dT%H%M%SZ')}.zip"
    )
    return buffer.getvalue(), filename
