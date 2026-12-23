#!/usr/bin/env python3
"""Container public gateway for stable same-origin UI/control routes."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

from src import container_server
from src.app_version import get_app_version
from src.bridge.active_task_snapshot import (
    LIFECYCLE_FILE_NAME,
    compact_task_rows,
    live_summary_from_snapshot,
    load_active_lifecycle_rows,
    load_fresh_snapshot,
    pipeline_is_active,
    snapshot_has_active_task,
    snapshot_path,
    task_state_summary_from_snapshot,
)
from src.bridge.pipeline_control_files import (
    read_pipeline_status,
    write_abort_request,
)
from src.bridge.pipeline_stall import (
    compute_pipeline_child_quiet_info,
    compute_pipeline_stall_info,
)
from src.bridge.server.static_files import StaticFileService
from src.bridge.stale_temp_cleanup import cleanup_stale_data_temps
from src.bridge.storage_task_rows import STORAGE_TASK_TYPES
from src.runtime_seed import seed_runtime_data
from src.shared.client_disconnect import is_expected_client_disconnect
from src.shared.http_server_capacity import CapacityThreadingHTTPServer

DEFAULT_INTERNAL_BRIDGE_PORT = 18080
DEFAULT_PROXY_TIMEOUT_SECONDS = 8.0
# Routes that legitimately do heavy work (multi-second registry/summary/scan jobs on
# modest hardware) get a longer proxy budget than the default hot-path cutoff.
HEAVY_ROUTE_PROXY_TIMEOUT_SECONDS = 60.0
CONTROL_PROXY_TIMEOUT_SECONDS = 1.0
SCHEDULE_BRIDGE_TIMEOUT_SECONDS = 2.5
SYNC_SUMMARY_BRIDGE_TIMEOUT_SECONDS = 1.5
# Admin's first call. Its bridge-side payload measures p95 934 ms / max 1036 ms
# on a Pi with a run active, so the old 0.75 s cutoff abandoned healthy
# bootstraps; the fallback it then built cost ~1.3 s more because it makes its
# own bridge calls, which left the Admin page on "data delayed; retrying" after
# every navigation. 3 s keeps ~3x headroom over the observed maximum.
ADMIN_BOOTSTRAP_PROXY_TIMEOUT_SECONDS = 3.0

# Diagnostic reads the Admin page polls on a timer. A bridge-side stall used to
# surface as a 504 here, which the page then read as "bridge offline"; the last
# good reading is far more useful than an error, so it is kept and served marked
# stale. Bounded so a payload from an hour ago is never presented as current.
_LAST_GOOD_GET_ROUTES = frozenset({"/ops/storage-health"})
_LAST_GOOD_MAX_AGE_S = 300.0
_LAST_GOOD_BODIES: dict[str, tuple[float, bytes]] = {}
_LAST_GOOD_LOCK = threading.Lock()


def _remember_last_good(path: str, body: bytes) -> None:
    with _LAST_GOOD_LOCK:
        _LAST_GOOD_BODIES[path] = (time.monotonic(), body)


def _stale_last_good_payload(path: str) -> dict[str, Any] | None:
    with _LAST_GOOD_LOCK:
        entry = _LAST_GOOD_BODIES.get(path)
    if entry is None:
        return None
    age_s = time.monotonic() - entry[0]
    if age_s > _LAST_GOOD_MAX_AGE_S:
        return None
    try:
        payload = json.loads(entry[1].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    return {
        **payload,
        "stale": True,
        "gatewayFallback": True,
        "staleAgeS": round(max(0.0, age_s), 1),
    }


# Heavy GET routes: exact path or prefix match. Sub-resource prefixes use a trailing
# slash so they cannot accidentally match their parent.
_HEAVY_GET_EXACT = frozenset(
    {
        "/admin/ops-tab-counts",
        "/ops/dashboard-health",
        "/ops/browser-probe",
        "/ops/support-bundle",
        "/ops/storage-maintenance/preview",
        "/registry/sources",
        "/source-policy/recommendations",
    }
)
_HEAVY_GET_PREFIXES = ("/registry/conflicts",)

# Heavy POST routes (mutations that scan/derive across large registries).
_HEAVY_POST_EXACT = frozenset(
    {
        "/dedup/review-action",
        "/dedup/clear-review-state",
        "/dedup/merge-clusters",
        "/registry/conflicts/auto-demote-safe",
        "/registry/conflicts/check-sources",
        "/sources/manual",
        "/registry/approve",
        "/registry/reject",
        "/registry/delete",
        "/registry/sheet-cleanup",
        "/registry/restore-rejected",
        "/registry/demote-active",
        "/sources/check",
        "/discovery/check-source",
        "/discovery/start",
        "/tasks/run-fetcher",
        "/tasks/run-jobs-pipeline",
        "/tasks/run-jobs-bootstrap",
        "/ops/storage-reclaim",
        "/ops/storage-reclaim/cancel",
        "/ops/backups/restore-upload",
    }
)


def _proxy_timeout_for(method: str, path: str) -> float:
    normalised = str(path or "").strip() or "/"
    if method.upper() == "GET":
        if normalised in _HEAVY_GET_EXACT:
            return HEAVY_ROUTE_PROXY_TIMEOUT_SECONDS
        for prefix in _HEAVY_GET_PREFIXES:
            if normalised.startswith(prefix):
                return HEAVY_ROUTE_PROXY_TIMEOUT_SECONDS
    elif method.upper() in {"POST", "PUT", "PATCH", "DELETE"}:
        if normalised in _HEAVY_POST_EXACT or normalised.startswith("/fetcher/"):
            return HEAVY_ROUTE_PROXY_TIMEOUT_SECONDS
    return DEFAULT_PROXY_TIMEOUT_SECONDS


def _coerce_port(value: Any, default: int) -> int:
    try:
        port = int(str(value or "").strip())
    except (TypeError, ValueError):
        return int(default)
    return port if 1 <= port <= 65535 else int(default)


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, ensure_ascii=True, separators=(",", ":")).encode("utf-8")


def _read_json_file(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_json_file(path: Path, payload: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    # Unique per write: two concurrent requests (or a timed-out one still running)
    # used to share one fixed ``.tmp`` name, so one replace removed the file under
    # the other and raised FileNotFoundError, and a crash left the file behind.
    tmp = target.with_name(
        f"{target.name}.{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}.tmp"
    )
    try:
        tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
        for attempt in range(10):
            try:
                tmp.replace(target)
                break
            except PermissionError:
                # Windows refuses a replace while another writer is swapping the same
                # destination; each writer has its own temp, so a short retry wins.
                if attempt == 9:
                    raise
                time.sleep(0.01 * (attempt + 1))
    except BaseException:
        with suppress(OSError):
            tmp.unlink()
        raise


def _route_path(raw_path: str) -> str:
    return str(urlparse(raw_path).path or "/").strip() or "/"


def _query_params(raw_path: str) -> dict[str, list[str]]:
    return parse_qs(urlparse(raw_path).query, keep_blank_values=True)


def _forwardable_headers(headers: Any) -> dict[str, str]:
    forwarded: dict[str, str] = {}
    for name in ("accept", "accept-encoding", "authorization", "content-type"):
        value = headers.get(name)
        if value:
            forwarded[name.title()] = str(value)
    return forwarded


class _GatewayHttpServer(CapacityThreadingHTTPServer):
    """Gateway listener: default 5-deep backlog could not absorb asset bursts."""

    accept_metrics_name = "gateway"


class _GatewayState:
    def __init__(
        self,
        *,
        data_dir: Path,
        static_root: Path,
        internal_base_url: str,
        bridge_process: Any,
    ) -> None:
        self.data_dir = Path(data_dir)
        self.static_service = StaticFileService(
            static_root=Path(static_root).resolve(),
            data_dir=Path(data_dir).resolve(),
        )
        self.internal_base_url = internal_base_url.rstrip("/")
        parsed_internal = urlparse(self.internal_base_url)
        self.internal_host = str(parsed_internal.hostname or "127.0.0.1")
        self.internal_port = _coerce_port(parsed_internal.port, DEFAULT_INTERNAL_BRIDGE_PORT)
        self.bridge_process = bridge_process
        self.started_at = _now_iso()
        cleanup_stale_data_temps(self.data_dir)

    def bridge_alive(self) -> bool:
        return self.bridge_process.poll() is None

    def bridge_listening(self, *, timeout: float = 0.15) -> bool:
        if not self.bridge_alive():
            return False
        try:
            with socket.create_connection(
                (self.internal_host, self.internal_port), timeout=float(timeout)
            ):
                return True
        except OSError:
            return False

    def ready_payload(self) -> dict[str, Any]:
        alive = self.bridge_alive()
        listening = self.bridge_listening()
        return {
            "ok": True,
            "service": "baluffo-container-gateway",
            "status": "healthy" if listening else "degraded",
            "summaryView": True,
            "detailLevel": "ready",
            "timestamp": _now_iso(),
            "startupReady": True,
            "desktopMode": False,
            "runtime": {"mode": "container", "localDataMode": "bridge"},
            "appVersion": get_app_version(),
            "bridge": {
                "mode": "internal",
                "alive": alive,
                "listening": listening,
                "exitCode": self.bridge_process.poll(),
            },
            "gateway": {"startedAt": self.started_at},
        }

    def pipeline_status_payload(self) -> dict[str, Any]:
        payload = read_pipeline_status(
            self.data_dir,
            app_version=get_app_version(),
            now_iso=_now_iso(),
        )
        payload["gatewayReady"] = True
        payload["bridgeAlive"] = self.bridge_alive()
        payload["bridgeListening"] = self.bridge_listening()
        payload.pop("stallInfo", None)
        payload.pop("childQuiet", None)
        stall = compute_pipeline_stall_info(payload, parse_iso=self._parse_iso_datetime)
        if stall:
            payload["stallInfo"] = stall
        else:
            quiet = compute_pipeline_child_quiet_info(payload, parse_iso=self._parse_iso_datetime)
            if quiet:
                payload["childQuiet"] = quiet
        return payload

    def _fresh_active_snapshot(self) -> dict[str, Any] | None:
        return load_fresh_snapshot(snapshot_path(self.data_dir))

    def _sync_summary_cache_path(self) -> Path:
        return self.data_dir / "sync-status-summary-cache.json"

    def _schedule_cache_path(self) -> Path:
        return self.data_dir / "jobs-pipeline-schedule-cache.json"

    def _cache_sync_summary(self, payload: dict[str, Any]) -> None:
        config = payload.get("config")
        if not isinstance(config, dict):
            return
        if str(config.get("state") or "").strip().lower() == "disabled" and not config.get("ready"):
            return
        _write_json_file(self._sync_summary_cache_path(), dict(payload))

    def sync_status_summary_payload(self) -> dict[str, Any]:
        bridge_payload = self._bridge_json_payload(
            "/sync/status?view=summary",
            timeout=SYNC_SUMMARY_BRIDGE_TIMEOUT_SECONDS,
        )
        if bridge_payload:
            self._cache_sync_summary(bridge_payload)
            return bridge_payload
        cached = _read_json_file(self._sync_summary_cache_path())
        if cached:
            return {
                **cached,
                "ok": True,
                "summaryView": True,
                "degraded": True,
                "delayed": True,
                "source": "container-gateway-sync-cache",
                "gatewayReady": True,
                "bridgeAlive": self.bridge_alive(),
                "bridgeListening": self.bridge_listening(),
            }
        return {
            "ok": True,
            "summaryView": True,
            "detailLevel": "summary",
            "degraded": True,
            "delayed": True,
            "source": "container-gateway-sync-delayed",
            "runtime": {"state": "delayed", "message": "Sync status delayed."},
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
        }

    def _hot_snapshot_is_active(
        self,
        snapshot: dict[str, Any] | None,
        pipeline_status: dict[str, Any],
    ) -> bool:
        return bool(
            (snapshot and snapshot_has_active_task(snapshot)) or pipeline_is_active(pipeline_status)
        )

    def _with_active_storage_rows(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Add a running storage pass to a hot-snapshot payload.

        Fetch, discovery, sync and pipeline workers write the snapshot; a
        storage pass writes only the lifecycle ledger, so the snapshot cannot
        carry it. Appending the ledger rows keeps a concurrent pass visible.
        """
        rows = load_active_lifecycle_rows(
            self.data_dir / LIFECYCLE_FILE_NAME,
            task_types=STORAGE_TASK_TYPES,
        )
        if not rows:
            return payload
        tasks = compact_task_rows([*(payload.get("tasks") or []), *rows])
        return {**payload, "tasks": tasks, "count": len(tasks)}

    def _lifecycle_task_state_payload(
        self, pipeline_status: dict[str, Any]
    ) -> dict[str, Any] | None:
        rows = load_active_lifecycle_rows(self.data_dir / LIFECYCLE_FILE_NAME)
        if not rows:
            return None
        snapshot_at = max(
            (str(row.get("heartbeatAt") or row.get("startedAt") or "") for row in rows),
            default="",
        )
        payload = task_state_summary_from_snapshot(
            {"summary": True, "snapshotAt": snapshot_at, "tasks": rows},
            pipeline_status=pipeline_status,
        )
        if payload is None or int(payload.get("count") or 0) <= 0:
            return None
        return {
            **payload,
            "source": "container-gateway-lifecycle",
            "hotSnapshot": False,
            "snapshotAt": snapshot_at,
        }

    def task_state_summary_payload(self) -> dict[str, Any] | None:
        pipeline_status = self.pipeline_status_payload()
        snapshot = self._fresh_active_snapshot()
        if self._hot_snapshot_is_active(snapshot, pipeline_status):
            payload = task_state_summary_from_snapshot(snapshot, pipeline_status=pipeline_status)
            return self._with_active_storage_rows(payload) if payload is not None else None
        lifecycle_payload = self._lifecycle_task_state_payload(pipeline_status)
        if lifecycle_payload is not None:
            return lifecycle_payload
        return {
            "tasks": [],
            "count": 0,
            "summary": True,
            "summaryView": True,
            "source": "container-gateway-idle",
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
            "pipeline": pipeline_status,
        }

    def task_live_summary_payload(self, task_type: str) -> dict[str, Any] | None:
        pipeline_status = self.pipeline_status_payload()
        snapshot = self._fresh_active_snapshot()
        if not self._hot_snapshot_is_active(snapshot, pipeline_status):
            normalized_task_type = str(task_type or "").strip().lower()
            return {
                "ok": True,
                "summaryView": True,
                "taskType": normalized_task_type,
                "active": False,
                "status": "idle",
                "tasks": [],
                "workItems": [],
                "recentEvents": [],
                "source": "container-gateway-idle",
                "gatewayReady": True,
                "bridgeAlive": self.bridge_alive(),
                "bridgeListening": self.bridge_listening(),
                "pipeline": pipeline_status,
            }
        return live_summary_from_snapshot(snapshot, task_type, pipeline_status=pipeline_status)

    def pipeline_schedule_payload(self) -> dict[str, Any]:
        path = self.data_dir / "jobs-pipeline-schedule-config.json"
        saved_config: dict[str, Any] = {}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                saved_config = raw
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            saved_config = {}
        enabled = bool(saved_config.get("enabled", False))
        interval_hours = saved_config.get("intervalHours")
        configured_at = str(saved_config.get("configuredAt") or "").strip()
        schedule: dict[str, Any] = {"enabled": enabled}
        if isinstance(interval_hours, int | float) and interval_hours > 0:
            schedule["intervalHours"] = int(interval_hours)
        if enabled and configured_at:
            schedule["configuredAt"] = configured_at
        pipeline_status = self.pipeline_status_payload()
        computed = self._pipeline_schedule_status_fallback(
            enabled=enabled,
            interval_hours=int(schedule.get("intervalHours") or 0),
            configured_at=configured_at,
            pipeline_status=pipeline_status,
        )
        last_pipeline_finished_at = str(computed.get("lastPipelineFinishedAt") or "")
        next_run_at = str(computed.get("nextRunAt") or "")
        due = bool(computed.get("due"))
        schedule_delayed = False
        if due and not last_pipeline_finished_at:
            due = False
            next_run_at = ""
            schedule_delayed = True
        status = {
            "enabled": enabled,
            "pending": bool(computed.get("pending")),
            "due": due,
            "nextRunAt": next_run_at,
            "lastPipelineFinishedAt": last_pipeline_finished_at,
            "lastTriggerRunId": "",
            "lastTriggerError": "",
            "pipeline": pipeline_status,
        }
        if computed.get("nextAfterCurrentCompletes"):
            status["nextAfterCurrentCompletes"] = True
        if schedule_delayed:
            status["scheduleDelayed"] = True
            status["scheduleAuthority"] = "degraded"
        return {
            "ok": True,
            "summaryView": True,
            "degraded": True,
            "source": "container-gateway-fallback",
            "savedConfig": schedule,
            "status": status,
            "schedule": {"pipeline": {**status, **schedule}},
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
        }

    def _datetime_is_past_or_due(self, value: Any) -> bool:
        parsed = self._parse_iso_datetime(value)
        if parsed is None:
            return False
        now = datetime.now(parsed.tzinfo) if parsed.tzinfo is not None else datetime.now()
        return now >= parsed

    def _schedule_payload_has_active_past_next_run(self, payload: dict[str, Any] | None) -> bool:
        if not isinstance(payload, dict):
            return False
        status = payload.get("status")
        if not isinstance(status, dict):
            schedule = payload.get("schedule")
            if isinstance(schedule, dict):
                status = schedule.get("pipeline")
        if not isinstance(status, dict):
            return False
        pipeline = status.get("pipeline")
        active = bool(isinstance(pipeline, dict) and pipeline.get("active"))
        if not active:
            active = bool(self.pipeline_status_payload().get("active"))
        return bool(active and self._datetime_is_past_or_due(status.get("nextRunAt")))

    def _cache_schedule_payload(self, payload: dict[str, Any]) -> None:
        if self._schedule_payload_has_active_past_next_run(payload):
            return
        status = payload.get("status")
        if isinstance(status, dict) and self._datetime_is_past_or_due(status.get("nextRunAt")):
            return
        _write_json_file(self._schedule_cache_path(), dict(payload))

    def jobs_pipeline_schedule_payload(self) -> dict[str, Any]:
        bridge_payload = self._bridge_json_payload(
            "/tasks/jobs-pipeline-schedule",
            timeout=SCHEDULE_BRIDGE_TIMEOUT_SECONDS,
        )
        if bridge_payload and not self._schedule_payload_has_active_past_next_run(bridge_payload):
            self._cache_schedule_payload(bridge_payload)
            return bridge_payload
        cached = _read_json_file(self._schedule_cache_path())
        if cached and not self._schedule_payload_has_active_past_next_run(cached):
            return {
                **cached,
                "degraded": True,
                "delayed": True,
                "source": "container-gateway-schedule-cache",
                "gatewayReady": True,
                "bridgeAlive": self.bridge_alive(),
                "bridgeListening": self.bridge_listening(),
            }
        return self.pipeline_schedule_payload()

    def _bridge_json_payload(self, path: str, *, timeout: float = 0.5) -> dict[str, Any] | None:
        if not self.bridge_alive() or not self.bridge_listening(timeout=0.05):
            return None
        target = f"{self.internal_base_url}{path}"
        request = Request(target, method="GET", headers={"Accept": "application/json"})
        try:
            with urlopen(request, timeout=max(0.1, float(timeout))) as response:
                body = response.read()
                charset = response.headers.get_content_charset() or "utf-8"
            payload = json.loads(body.decode(charset, errors="replace") or "{}")
        except (
            HTTPError,
            OSError,
            TimeoutError,
            URLError,
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValueError,
        ):
            return None
        return payload if isinstance(payload, dict) else None

    @staticmethod
    def _schedule_from_pipeline_schedule_payload(
        payload: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        if not isinstance(payload, dict):
            return None
        schedule = payload.get("schedule")
        if isinstance(schedule, dict) and isinstance(schedule.get("pipeline"), dict):
            return schedule
        status = payload.get("status")
        if not isinstance(status, dict):
            return None
        saved_config = payload.get("savedConfig")
        saved = saved_config if isinstance(saved_config, dict) else {}
        pipeline = dict(status)
        if "enabled" not in pipeline and "enabled" in saved:
            pipeline["enabled"] = bool(saved.get("enabled"))
        if "intervalHours" not in pipeline:
            try:
                interval_hours = int(saved.get("intervalHours") or 0)
            except (TypeError, ValueError):
                interval_hours = 0
            if interval_hours > 0:
                pipeline["intervalHours"] = interval_hours
        return {"pipeline": pipeline}

    def _admin_schedule_payload(self) -> dict[str, Any]:
        bridge_payload = self.jobs_pipeline_schedule_payload()
        bridge_schedule = self._schedule_from_pipeline_schedule_payload(bridge_payload)
        if bridge_schedule is not None:
            source = str(bridge_payload.get("source") or "container-gateway-bridge-schedule")
            schedule_delayed = bool(
                bridge_payload.get("scheduleDelayed")
                or bridge_payload.get("delayed")
                or source in {"container-gateway-fallback", "container-gateway-schedule-cache"}
            )
            return {
                "ok": True,
                "summaryView": True,
                "degraded": True,
                "source": source,
                "schedule": bridge_schedule,
                "savedConfig": bridge_payload.get("savedConfig") or {},
                "status": bridge_payload.get("status") or {},
                "scheduleDelayed": schedule_delayed,
                "gatewayReady": True,
                "bridgeAlive": self.bridge_alive(),
                "bridgeListening": self.bridge_listening(),
            }
        fallback = self.pipeline_schedule_payload()
        return {
            "ok": True,
            "summaryView": True,
            "degraded": True,
            "source": "container-gateway-fallback",
            "schedule": fallback.get("schedule") or {},
            "savedConfig": fallback.get("savedConfig") or {},
            "status": fallback.get("status") or {},
            "scheduleDelayed": True,
            "message": "Pipeline schedule delayed; retrying authoritative schedule route.",
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
        }

    @staticmethod
    def _parse_iso_datetime(value: Any) -> datetime | None:
        text = str(value or "").strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            return None

    def _lifecycle_rows(self) -> list[dict[str, Any]]:
        path = self.data_dir / "jobs-lifecycle-state.json"
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            return []
        rows = raw.get("rows") if isinstance(raw, dict) else []
        if not isinstance(rows, list):
            return []
        return [dict(row) for row in rows if isinstance(row, dict)]

    def _latest_terminal_pipeline_row(self) -> dict[str, Any] | None:
        candidates: list[tuple[datetime, int, dict[str, Any]]] = []
        for index, row in enumerate(self._lifecycle_rows()):
            task_type = str(row.get("taskType") or row.get("type") or "").strip().lower()
            if task_type != "pipeline":
                continue
            finished_at = str(row.get("finishedAt") or "").strip()
            parsed = self._parse_iso_datetime(finished_at)
            if parsed is None:
                continue
            candidates.append((parsed, index, dict(row)))
        if not candidates:
            return None
        return max(candidates, key=lambda item: (item[0], item[1]))[2]

    def _pipeline_schedule_status_fallback(
        self,
        *,
        enabled: bool,
        interval_hours: int,
        configured_at: str,
        pipeline_status: dict[str, Any],
    ) -> dict[str, Any]:
        active = bool(pipeline_status.get("active") or pipeline_status.get("running"))
        if not enabled:
            return {
                "pending": False,
                "due": False,
                "nextRunAt": "",
                "lastPipelineFinishedAt": "",
            }
        last_row = self._latest_terminal_pipeline_row()
        last_finished_at = str((last_row or {}).get("finishedAt") or "").strip()
        if not last_finished_at:
            status_stage = (
                str(pipeline_status.get("stage") or pipeline_status.get("status") or "")
                .strip()
                .lower()
            )
            pipeline_finished_at = str(pipeline_status.get("finishedAt") or "").strip()
            if (
                pipeline_finished_at
                and not active
                and status_stage
                in {
                    "completed",
                    "succeeded",
                    "failed",
                    "canceled",
                    "cancelled",
                    "aborted",
                }
            ):
                last_finished_at = pipeline_finished_at
        last_finished = self._parse_iso_datetime(last_finished_at)
        if last_finished is not None and interval_hours > 0:
            next_run_at = last_finished + timedelta(hours=interval_hours)
            now = (
                datetime.now(next_run_at.tzinfo)
                if next_run_at.tzinfo is not None
                else datetime.now()
            )
            due = now >= next_run_at
            if active and due:
                return {
                    "pending": False,
                    "due": False,
                    "nextRunAt": "",
                    "lastPipelineFinishedAt": last_finished_at,
                    "blockedByActiveRun": True,
                    "activeScheduledRun": True,
                    "nextAfterCurrentCompletes": True,
                }
            return {
                "pending": False,
                "due": due,
                "nextRunAt": next_run_at.isoformat(),
                "lastPipelineFinishedAt": last_finished_at,
            }
        if interval_hours > 0:
            anchor = self._pipeline_schedule_anchor_datetime(configured_at)
            next_run_at = anchor + timedelta(hours=interval_hours)
            now = (
                datetime.now(next_run_at.tzinfo)
                if next_run_at.tzinfo is not None
                else datetime.now()
            )
            due = now >= next_run_at
            if active and due:
                return {
                    "pending": False,
                    "due": False,
                    "nextRunAt": "",
                    "lastPipelineFinishedAt": last_finished_at,
                    "blockedByActiveRun": True,
                    "activeScheduledRun": True,
                    "nextAfterCurrentCompletes": True,
                }
            return {
                "pending": False,
                "due": due,
                "nextRunAt": next_run_at.isoformat(),
                "lastPipelineFinishedAt": last_finished_at,
            }
        return {
            "pending": False,
            "due": not active,
            "nextRunAt": "",
            "lastPipelineFinishedAt": last_finished_at,
            **({"nextAfterCurrentCompletes": True} if active else {}),
        }

    def _pipeline_schedule_anchor_datetime(self, configured_at: str) -> datetime:
        parsed = self._parse_iso_datetime(configured_at)
        if parsed is not None:
            return parsed
        try:
            mtime = (self.data_dir / "jobs-pipeline-schedule-config.json").stat().st_mtime
            return datetime.fromtimestamp(mtime, tz=UTC)
        except OSError:
            return datetime.now(UTC)

    def _dashboard_health_summary_payload_with_schedule(
        self, schedule_payload: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            "ok": True,
            "status": "degraded",
            "summaryView": True,
            "detailLevel": "summary",
            "degraded": True,
            "source": "container-gateway-fallback",
            "alerts": [],
            "alertsEvaluated": False,
            "alertBasis": "gateway-degraded",
            "suppressedAlertsCount": 0,
            "kpis": {},
            "kpisDelayed": True,
            "schedule": schedule_payload.get("schedule") or {},
            "scheduleDelayed": bool(schedule_payload.get("scheduleDelayed")),
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
            "message": "Admin data delayed; retrying.",
        }

    def dashboard_health_summary_payload(self) -> dict[str, Any]:
        schedule_payload = self._admin_schedule_payload()
        return self._dashboard_health_summary_payload_with_schedule(schedule_payload)

    def admin_bootstrap_payload(self) -> dict[str, Any]:
        task_state = self.task_state_summary_payload() or {}
        schedule_payload = self._admin_schedule_payload()
        return {
            "ok": True,
            "summaryView": True,
            "degraded": True,
            "source": "container-gateway-fallback",
            "app": self.ready_payload(),
            "overview": {"degraded": True, "delayed": True},
            "ops": self._dashboard_health_summary_payload_with_schedule(schedule_payload),
            "tasks": {
                "current": task_state.get("tasks") or [],
                "recent": [],
                "summary": True,
                "source": task_state.get("source") or "container-gateway-fallback",
            },
            "sync": {"ok": True, "summaryView": True, "degraded": True, "delayed": True},
            "registrySummary": {
                "ok": True,
                "summaryStatus": "unavailable",
                "degraded": True,
                "delayed": True,
            },
            "schedule": schedule_payload.get("schedule") or {},
            "pipeline": self.pipeline_status_payload(),
            "gatewayReady": True,
            "bridgeAlive": self.bridge_alive(),
            "bridgeListening": self.bridge_listening(),
            "message": "Admin data delayed; retrying.",
        }


class _GatewayHandler(BaseHTTPRequestHandler):
    gateway_state: _GatewayState | None = None

    def _state(self) -> _GatewayState:
        if self.gateway_state is None:
            raise RuntimeError("container gateway state is not configured")
        return self.gateway_state

    def handle_one_request(self) -> None:
        """Drop a response whose client already left instead of logging it.

        A proxied 504 is the last write of a slow route, so the tab is often
        gone before it lands. The bridge and the desktop site already swallow
        that write; the perf gate dumps the container logs, where the
        socketserver traceback is only noise, so this closes quietly too.
        """
        try:
            return super().handle_one_request()
        except OSError as exc:
            if is_expected_client_disconnect(exc):
                self.close_connection = True
                return
            raise

    def log_message(self, format: str, *args: Any) -> None:
        if str(os.environ.get("BALUFFO_GATEWAY_QUIET_REQUESTS") or "").lower() in {
            "1",
            "true",
            "yes",
        }:
            return
        super().log_message(format, *args)

    def send_json(self, payload: Any, status: int = 200) -> None:
        body = _json_bytes(payload)
        self.send_response(int(status or 200))
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def send_bytes(
        self,
        body: bytes,
        *,
        content_type: str,
        filename: str = "",
        disposition: str = "inline",
        status: int = 200,
        cache_control: str = "no-store",
        content_encoding: str = "",
        etag: str | None = None,
    ) -> None:
        if etag and int(status or 200) == 200:
            incoming = self.headers.get("If-None-Match")
            if incoming and incoming.strip() == etag.strip():
                self.send_response(304)
                self.send_header("ETag", etag)
                self.send_header("Cache-Control", str(cache_control or "no-store"))
                self.end_headers()
                return
        self.send_response(int(status or 200))
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", cache_control)
        if etag:
            self.send_header("ETag", etag)
        if content_encoding:
            self.send_header("Content-Encoding", content_encoding)
        if filename:
            safe_filename = str(filename).replace('"', "")
            safe_disposition = (
                "attachment" if str(disposition).lower() == "attachment" else "inline"
            )
            self.send_header(
                "Content-Disposition", f'{safe_disposition}; filename="{safe_filename}"'
            )
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _proxy(
        self,
        *,
        timeout: float = DEFAULT_PROXY_TIMEOUT_SECONDS,
        _cached_body: bytes | None = None,
        cache_key: str | None = None,
    ) -> None:
        state = self._state()
        target = f"{state.internal_base_url}{self.path}"
        body: bytes | None = _cached_body
        if self.command.upper() in {"POST", "PUT", "PATCH"} and body is None:
            length = int(self.headers.get("content-length") or 0)
            body = self.rfile.read(max(0, length))
        request = Request(
            target,
            data=body,
            method=self.command.upper(),
            headers=_forwardable_headers(self.headers),
        )
        try:
            with urlopen(request, timeout=float(timeout)) as response:
                status = int(response.status or 200)
                if (
                    self.command.upper() == "GET"
                    and self.path.split("?", 1)[0] == "/ops/backups/download"
                ):
                    self._send_proxied_stream(status, response.headers, response)
                    return
                response_body = response.read()
                if cache_key and status == 200:
                    _remember_last_good(cache_key, response_body)
                self._send_proxied_response(status, response.headers, response_body)
        except HTTPError as exc:
            body = exc.read()
            if cache_key and int(exc.code or 0) == 504:
                stale = _stale_last_good_payload(cache_key)
                if stale is not None:
                    self.send_json(stale)
                    return
            self._send_proxied_response(int(exc.code or 500), exc.headers, body)
        except (OSError, TimeoutError, URLError) as exc:
            if cache_key:
                stale = _stale_last_good_payload(cache_key)
                if stale is not None:
                    self.send_json(stale)
                    return
            self.send_json(
                {
                    "ok": False,
                    "error": "bridge_degraded",
                    "detail": str(exc),
                    "gatewayReady": True,
                },
                status=504,
            )

    def _proxy_or_fallback(
        self,
        fallback_payload: Any,
        *,
        timeout: float = 0.75,
    ) -> None:
        state = self._state()
        if not state.bridge_alive() or not state.bridge_listening(timeout=0.05):
            self.send_json(fallback_payload() if callable(fallback_payload) else fallback_payload)
            return
        target = f"{state.internal_base_url}{self.path}"
        request = Request(
            target,
            method=self.command.upper(),
            headers=_forwardable_headers(self.headers),
        )
        try:
            with urlopen(request, timeout=float(timeout)) as response:
                self._send_proxied_response(
                    int(response.status or 200),
                    response.headers,
                    response.read(),
                )
        except HTTPError as exc:
            if int(exc.code or 0) == 504:
                self.send_json(
                    fallback_payload() if callable(fallback_payload) else fallback_payload
                )
                return
            self._send_proxied_response(int(exc.code or 500), exc.headers, exc.read())
        except (OSError, TimeoutError, URLError):
            self.send_json(fallback_payload() if callable(fallback_payload) else fallback_payload)

    def _send_proxied_response(self, status: int, headers: Any, body: bytes) -> None:
        self.send_response(int(status or 200))
        blocked = {"connection", "content-length", "transfer-encoding", "server", "date"}
        for name, value in headers.items():
            if str(name).lower() in blocked:
                continue
            self.send_header(str(name), str(value))
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_proxied_stream(self, status: int, headers: Any, response: Any) -> None:
        self.send_response(int(status or 200))
        blocked = {"connection", "content-length", "transfer-encoding", "server", "date"}
        for name, value in headers.items():
            if str(name).lower() in blocked:
                continue
            self.send_header(str(name), str(value))
        length = headers.get("Content-Length")
        if length is None:
            self.send_header("Connection", "close")
            self.close_connection = True
        else:
            self.send_header("Content-Length", str(length))
        self.end_headers()
        while True:
            chunk = response.read(256 * 1024)
            if not chunk:
                break
            self.wfile.write(chunk)

    def _handle_abort(self) -> None:
        state = self._state()
        length = int(self.headers.get("content-length") or 0)
        raw = self.rfile.read(max(0, length))
        try:
            payload = json.loads(raw.decode("utf-8") or "{}")
        except (json.JSONDecodeError, UnicodeDecodeError):
            self.send_json({"ok": False, "error": "invalid_json"}, status=400)
            return
        task_type = str(payload.get("taskType") or payload.get("type") or "").strip().lower()
        run_id = str(payload.get("runId") or payload.get("id") or "").strip()
        if task_type == "pipeline" and run_id:
            accepted = write_abort_request(
                state.data_dir,
                run_id=run_id,
                task_type=task_type,
                reason=str(payload.get("reason") or "user_abort_requested").strip(),
                requested_at=_now_iso(),
            )
            try:
                request = Request(
                    f"{state.internal_base_url}{self.path}",
                    data=raw,
                    method="POST",
                    headers=_forwardable_headers(self.headers),
                )
                with urlopen(request, timeout=CONTROL_PROXY_TIMEOUT_SECONDS) as response:
                    self._send_proxied_response(
                        int(response.status or 200),
                        response.headers,
                        response.read(),
                    )
                    return
            except (HTTPError, OSError, TimeoutError, URLError):
                self.send_json(
                    {
                        **accepted,
                        "state": "abort_queued",
                        "deferred": True,
                        "gatewayAccepted": True,
                    },
                    status=202,
                )
                return
        self._proxy(timeout=DEFAULT_PROXY_TIMEOUT_SECONDS, _cached_body=raw)

    def _handle_gateway_control_get(self, path: str, view: str) -> bool:
        state = self._state()
        if path == "/tasks/jobs-pipeline-schedule":
            self.send_json(state.jobs_pipeline_schedule_payload())
            return True
        if path == "/ops/dashboard-health" and view == "summary":
            self._proxy_or_fallback(state.dashboard_health_summary_payload)
            return True
        if path == "/admin/bootstrap":
            self._proxy_or_fallback(
                state.admin_bootstrap_payload,
                timeout=ADMIN_BOOTSTRAP_PROXY_TIMEOUT_SECONDS,
            )
            return True
        return False

    def do_GET(self) -> None:
        state = self._state()
        path = _route_path(self.path)
        query = _query_params(self.path)
        if path == "/app/ready":
            self.send_json(state.ready_payload())
            return
        if path == "/tasks/run-jobs-pipeline-status":
            self.send_json(state.pipeline_status_payload())
            return
        view = str((query.get("view") or [""])[0] or "").strip().lower()
        if path == "/ops/task-state" and view == "summary":
            payload = state.task_state_summary_payload()
            if payload is not None:
                self.send_json(payload)
                return
        if path.startswith("/ops/task-live/") and view == "summary":
            task_type = path.removeprefix("/ops/task-live/").strip().lower()
            payload = state.task_live_summary_payload(task_type)
            if payload is not None:
                self.send_json(payload)
                return
        if path == "/sync/status" and view == "summary":
            self.send_json(state.sync_status_summary_payload())
            return
        if self._handle_gateway_control_get(path, view):
            return
        if state.static_service.handle_get(self, path=path):
            return
        self._proxy(
            timeout=_proxy_timeout_for("GET", path),
            cache_key=path if path in _LAST_GOOD_GET_ROUTES else None,
        )

    def do_POST(self) -> None:
        path = _route_path(self.path)
        if path == "/tasks/abort":
            self._handle_abort()
            return
        self._proxy(timeout=_proxy_timeout_for("POST", path))

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", "0")
        self.end_headers()


def _make_gateway_handler(state: _GatewayState) -> type[BaseHTTPRequestHandler]:
    return type("GatewayHandler", (_GatewayHandler,), {"gateway_state": state})


def _spawn_bridge(config: Any, *, internal_port: int) -> subprocess.Popen[bytes]:
    command = [
        sys.executable,
        "-m",
        "src.container_server",
        "--host",
        "127.0.0.1",
        "--port",
        str(internal_port),
        "--data-dir",
        str(config.data_dir),
        "--log-format",
        str(config.log_format or "jsonl"),
    ]
    if getattr(config, "quiet_requests", False):
        command.append("--quiet-requests")
    env = dict(os.environ)
    env["BALUFFO_INTERNAL_BRIDGE"] = "1"
    return subprocess.Popen(command, cwd=str(config.root), env=env)


def _start_exit_monitor(process: subprocess.Popen[bytes]) -> None:
    def _monitor() -> None:
        code = process.wait()
        os._exit(int(code or 1))

    thread = threading.Thread(target=_monitor, name="baluffo-bridge-monitor", daemon=True)
    thread.start()


def _start_registry_conflicts_warmup(internal_base_url: str) -> None:
    """Pre-warm the registry-conflicts full cache after the bridge is up.

    First user click on Admin->Conflicts pays ~3 s on Pi-class hardware when the
    mtime-keyed payload cache in ``registry-conflicts-full.json`` is missing or
    stale. Firing one warm GET here means the first user click reads cache.

    ponytail: single GET, single thread, no retry storm, no schedule. If the
    bridge never comes up we exit silently — the user's click will just do the
    work itself, no harm done.
    """

    warm_url = f"{internal_base_url.rstrip('/')}/registry/conflicts?view=full"
    ready_url = f"{internal_base_url.rstrip('/')}/app/ready"

    def _warm() -> None:
        # Wait for the bridge to actually accept connections before we burn a
        # 60s proxy timeout on a route that's not yet serving.
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            try:
                with urlopen(ready_url, timeout=2.0) as response:
                    if response.status == 200:
                        break
            except (OSError, HTTPError, URLError):
                time.sleep(0.5)
        else:
            # Bridge never got ready within the window; don't block startup.
            return
        try:
            with urlopen(warm_url, timeout=60.0) as response:
                # Read a few bytes so the request isn't aborted before the bridge
                # finishes writing the cache; discarding the body is the point —
                # we only care about the cache write side effect on the bridge.
                response.read(1024)
        except (OSError, HTTPError, URLError):
            # Warming is opportunistic. Log to stderr for diagnosis and move on.
            print(
                "[container_gateway] registry-conflicts warmup failed (non-fatal)",
                file=sys.stderr,
            )

    thread = threading.Thread(target=_warm, name="baluffo-registry-conflicts-warmup", daemon=True)
    thread.start()


def _terminate_bridge(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return
    with suppress(OSError):
        process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        with suppress(OSError):
            process.kill()


def main(argv: list[str] | None = None) -> int:
    config = container_server.parse_args(argv)
    seed_runtime_data(Path(config.data_dir), source_root=Path(config.root), overwrite=False)
    internal_port = _coerce_port(
        os.environ.get("BALUFFO_INTERNAL_BRIDGE_PORT"),
        DEFAULT_INTERNAL_BRIDGE_PORT,
    )
    bridge = _spawn_bridge(config, internal_port=internal_port)
    _start_exit_monitor(bridge)
    internal_base_url = f"http://127.0.0.1:{internal_port}"
    _start_registry_conflicts_warmup(internal_base_url)
    state = _GatewayState(
        data_dir=Path(config.data_dir),
        static_root=Path(config.root),
        internal_base_url=internal_base_url,
        bridge_process=bridge,
    )
    handler_cls = _make_gateway_handler(state)
    server = _GatewayHttpServer((str(config.host), int(config.port)), handler_cls)
    server.daemon_threads = True
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        return 0
    finally:
        server.server_close()
        _terminate_bridge(bridge)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
