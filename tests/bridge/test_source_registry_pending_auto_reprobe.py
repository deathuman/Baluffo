"""Startup automatic bounded card/browser re-probe for weak static pending pages."""

from __future__ import annotations

import json
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from src.bridge import admin_task_runtime
from src.bridge import source_registry_pending_auto_reprobe as auto_reprobe
from src.bridge import source_registry_seed_sync as seed_sync
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_tombstones import load_tombstones
from src.bridge.storage_health import get_storage_store
from src.source_registry import load_json_array, save_json_atomic
from src.source_registry_pending_cleanup import WEAK_STATIC_REPROBE_IDS

NOW = "2026-12-19T12:00:00+00:00"
OLD = "2026-12-01T00:00:00+00:00"
TARGET_A_URL = "https://athinkingape.com/careers/"
TARGET_A_ID = f"static:listing_url:{TARGET_A_URL}"
TARGET_B_URL = "https://bkomstudios.com/careers"
TARGET_B_ID = f"static:listing_url:{TARGET_B_URL}"
TARGET_C_URL = "https://fusegames.com/careers"
TARGET_C_ID = f"static:listing_url:{TARGET_C_URL}"
TARGET_D_URL = "https://bkomstudios.com/jobs"
TARGET_D_ID = f"static:listing_url:{TARGET_D_URL}"
TARGET_E_URL = "https://hangar13games.com/careers/"
TARGET_E_ID = f"static:listing_url:{TARGET_E_URL}"

_JOB_CARDS_HTML = """
<html><body><table class="jobs-table"><tbody>
  <tr class="job-row">
    <td><a href="/jobs/environment-artist">Environment Artist</a></td>
    <td>Remote</td><td>Permanent</td>
  </tr>
  <tr class="job-row">
    <td><a href="/jobs/technical-artist">Technical Artist</a></td>
    <td>Berlin, Germany</td><td>Contract</td>
  </tr>
</tbody></table></body></html>
"""
_EMPTY_HTML = "<html><body>No openings right now</body></html>"


def _row(row_id: str, url: str, studio: str, **overrides: Any) -> dict[str, Any]:
    return {
        "id": row_id,
        "name": studio,
        "studio": studio,
        "adapter": "static",
        "listing_url": url,
        "careersUrl": url,
        "registryState": "pending",
        "jobsFound": 2,
        "lastProbedAt": OLD,
        **overrides,
    }


def _write_state(
    root: Path, *, active: list[dict[str, Any]] | None = None, pending: list[dict[str, Any]]
) -> None:
    state = {"active": active or [], "pending": pending, "rejected": []}
    for bucket in ("active", "pending", "rejected"):
        (root / f"source-registry-{bucket}.json").write_text(
            json.dumps(state[bucket]), encoding="utf-8"
        )
    get_storage_store(root).set_authority_mode("sourceRegistry", "json", reason="test fixture")


def _write_applied_markers(root: Path) -> None:
    applied = {
        spec["migration_id"]: {"appliedAt": NOW, "backupPath": "old"}
        for spec in (
            seed_sync.PROVIDER_CUTOVER_SPEC,
            seed_sync.DATA_FIXES_SPEC,
            seed_sync.PENDING_CLEANUP_SPEC,
        )
    }
    save_json_atomic(
        seed_sync._marker_path(root),
        {"schemaVersion": 1, "appliedMigrations": applied},
    )


def _results_by_id(results: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {str(result.get("id") or ""): result for result in results}


def _registry_bytes(root: Path) -> dict[str, bytes]:
    return {
        path.name: path.read_bytes()
        for path in sorted(root.glob("source-registry-*"))
        if path.is_file()
        and not path.name.startswith(
            (
                "source-registry-pending-reprobe-state",
                "source-registry-seed-sync-backup-",
            )
        )
    }


def test_weak_static_reprobe_ids_match_the_audit_snapshot() -> None:
    assert len(WEAK_STATIC_REPROBE_IDS) == 41
    audit = Path(".state/audit-2026-12-18/retire_candidates.csv")
    if not audit.exists():
        return
    from src.source_registry_pending_cleanup import classify_weak_probe, load_weak_probes_csv

    probes = load_weak_probes_csv(audit)
    expected = frozenset(
        row_id
        for row_id, probe in probes.items()
        if classify_weak_probe(probe["http"], probe["jobs"]) == "reprobe"
    )
    assert WEAK_STATIC_REPROBE_IDS == expected


def test_run_seed_sync_auto_reprobes_targets_and_records_runtime_state(
    tmp_path: Path, monkeypatch: Any
) -> None:
    row_a = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    row_b = _row(
        TARGET_B_ID,
        TARGET_B_URL,
        "Bkom",
        weakSignal=True,
        pendingReason="gamedevmap",
        jobsFound=0,
    )
    row_c = _row(TARGET_C_ID, TARGET_C_URL, "Fuse")
    row_d = _row(TARGET_D_ID, TARGET_D_URL, "Bkom Jobs")
    row_e = _row(TARGET_E_ID, TARGET_E_URL, "Hangar 13")
    _write_state(tmp_path, pending=[row_a, row_b, row_c, row_d, row_e])
    _write_applied_markers(tmp_path)
    before_storage = _registry_bytes(tmp_path)
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        if url == TARGET_A_URL:
            return _JOB_CARDS_HTML
        if url == TARGET_B_URL:
            return _JOB_CARDS_HTML
        if url == TARGET_C_URL:
            return _EMPTY_HTML
        if url == TARGET_D_URL:
            raise RuntimeError("HTTP Error 403")
        raise TimeoutError("timed out")

    monkeypatch.setattr("src.source_discovery.web_search_fetch.fetch_text", fake_fetch)
    monkeypatch.setattr(
        "src.jobs.pipeline_source_loop.resolve_fetch_browser_fallback_helper",
        lambda: lambda _url, _timeout: ("", "browser blocked"),
    )

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["changed"] is True
    assert receipt["changedCount"] == 4
    auto = receipt["autoReprobe"]
    assert auto["ok"] is True
    assert auto["status"] == "applied"
    assert auto["probedCount"] == 5
    assert auto["approvedCount"] == 1
    assert auto["retiredCount"] == 2
    assert auto["keptPendingCount"] == 2
    assert auto["updatedPendingCount"] == 1
    assert auto["failedCount"] == 1
    assert auto["notPendingCount"] == 36
    assert auto["targetCount"] == 41
    by_id = _results_by_id(auto["results"])
    assert by_id[TARGET_A_ID]["outcome"] == "jobs_found"
    assert by_id[TARGET_A_ID]["action"] == "approved"
    assert by_id[TARGET_A_ID]["reason"] == "fresh_jobs"
    assert by_id[TARGET_B_ID]["action"] == "kept_pending"
    assert by_id[TARGET_B_ID]["reason"] == "weak_signal"
    assert by_id[TARGET_C_ID]["outcome"] == "zero_jobs"
    assert by_id[TARGET_C_ID]["action"] == "retired"
    assert by_id[TARGET_C_ID]["reason"] == "fresh_probe_zero_jobs"
    assert by_id[TARGET_D_ID]["outcome"] == "dead_or_blocked"
    assert by_id[TARGET_D_ID]["action"] == "retired"
    assert by_id[TARGET_D_ID]["reason"] == "fresh_probe_dead_or_blocked"
    assert by_id[TARGET_D_ID]["httpStatus"] == 403
    assert by_id[TARGET_E_ID]["outcome"] == "failed"
    assert by_id[TARGET_E_ID]["action"] == "kept_pending"
    assert by_id[TARGET_E_ID]["reason"] == "probe_failed"
    assert "timed out" in by_id[TARGET_E_ID]["error"]

    active = load_json_array(tmp_path / "source-registry-active.json", [])
    assert [row["id"] for row in active] == [TARGET_A_ID]
    assert active[0]["registryState"] == "active"
    assert active[0]["stateChangedBy"] == auto_reprobe.REPROBE_ACTOR
    assert active[0]["approvedBy"]
    assert active[0]["promotionReason"] == "fresh_reprobe_jobs_found"
    assert active[0]["jobsFound"] == 2
    assert active[0]["probeEvidenceSource"] == "pending_reprobe"
    assert active[0]["lastProbedAt"] == NOW

    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    pending_by_id = {row["id"]: row for row in pending}
    assert set(pending_by_id) == {TARGET_B_ID, TARGET_E_ID}
    assert pending_by_id[TARGET_B_ID]["weakSignal"] is True
    assert pending_by_id[TARGET_B_ID]["jobsFound"] == 2
    assert pending_by_id[TARGET_B_ID]["lastProbedAt"] == NOW
    assert pending_by_id[TARGET_E_ID] == row_e

    tombstones = load_tombstones(tmp_path / seed_sync.TOMBSTONES_FILENAME)
    assert set(tombstones) == {TARGET_C_ID, TARGET_D_ID}
    assert tombstones[TARGET_C_ID]["reason"] == "fresh_probe_zero_jobs"
    assert tombstones[TARGET_D_ID]["reason"] == "fresh_probe_dead_or_blocked"
    assert tombstones[TARGET_C_ID]["deletedBy"] == auto_reprobe.REPROBE_ACTOR
    assert tombstones[TARGET_C_ID]["migrationId"] == auto_reprobe.AUTO_REPROBE_MIGRATION_ID
    assert tombstones[TARGET_D_ID]["reprobeEvidence"]["httpStatus"] == 403

    backup_dir = Path(auto["backupPath"])
    assert backup_dir.is_dir()
    assert (backup_dir / "source-registry-pending.json").read_bytes() == before_storage[
        "source-registry-pending.json"
    ]

    state_path = auto_reprobe.auto_reprobe_state_path(tmp_path)
    assert Path(auto["statePath"]) == state_path
    assert auto["statePath"] == str(state_path)
    runtime_state = json.loads(state_path.read_text(encoding="utf-8"))
    assert runtime_state["schemaVersion"] == 1
    assert runtime_state["limits"] == {
        "maxTargets": 8,
        "timeBudgetSeconds": 10.0,
        "timeoutSeconds": 3,
        "recentHours": 24.0,
    }
    assert runtime_state["lastRun"]["probedCount"] == 5
    assert runtime_state["lastRun"]["results"] == auto["results"]
    assert runtime_state["targets"][TARGET_A_ID]["action"] == "approved"
    assert runtime_state["targets"][TARGET_E_ID]["reason"] == "probe_failed"
    assert "timed out" in runtime_state["targets"][TARGET_E_ID]["error"]

    after_first = _registry_bytes(tmp_path)
    backups_after_first = sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*"))
    second = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert second["ok"] is True
    assert second["status"] == "noop"
    assert second["changed"] is False
    assert second["autoReprobe"]["changed"] is False
    assert second["autoReprobe"]["probedCount"] == 0
    assert sorted(fetched) == sorted(
        [TARGET_A_URL, TARGET_B_URL, TARGET_C_URL, TARGET_D_URL, TARGET_E_URL]
    )
    second_by_id = _results_by_id(second["autoReprobe"]["results"])
    assert second_by_id[TARGET_B_ID]["reason"] == "probed_recently"
    assert second_by_id[TARGET_E_ID]["reason"] == "probed_recently"
    assert second_by_id[TARGET_A_ID]["reason"] == "already_active"
    assert second_by_id[TARGET_C_ID]["reason"] == "already_tombstoned"
    assert _registry_bytes(tmp_path) == after_first
    assert sorted(tmp_path.glob(f"{seed_sync.BACKUP_PREFIX}*")) == backups_after_first


def test_auto_reprobe_size_limit_caps_probes_and_skipped_row_runs_next_startup(
    tmp_path: Path,
) -> None:
    row_a = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape", lastProbedAt=OLD)
    row_b = _row(TARGET_B_ID, TARGET_B_URL, "Bkom", lastProbedAt="2026-12-02T00:00:00+00:00")
    _write_state(tmp_path, pending=[row_a, row_b])
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    first = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=fake_fetch,
        browser_fallback=False,
        max_targets=1,
        target_ids=(TARGET_A_ID, TARGET_B_ID),
    )

    assert fetched == [TARGET_A_URL]
    assert first["probedCount"] == 1
    assert first["approvedCount"] == 1
    assert first["skippedLimitCount"] == 1
    first_by_id = _results_by_id(first["results"])
    assert first_by_id[TARGET_A_ID]["action"] == "approved"
    assert first_by_id[TARGET_B_ID]["outcome"] == "skipped"
    assert first_by_id[TARGET_B_ID]["action"] == "none"
    assert first_by_id[TARGET_B_ID]["reason"] == "target_limit"
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [TARGET_B_ID]
    active = load_json_array(tmp_path / "source-registry-active.json", [])
    assert [row["id"] for row in active] == [TARGET_A_ID]

    second = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=fake_fetch,
        browser_fallback=False,
        max_targets=1,
        target_ids=(TARGET_A_ID, TARGET_B_ID),
    )

    assert fetched == [TARGET_A_URL, TARGET_B_URL]
    assert second["probedCount"] == 1
    assert second["approvedCount"] == 1
    assert load_json_array(tmp_path / "source-registry-pending.json", []) == []
    active_after = load_json_array(tmp_path / "source-registry-active.json", [])
    assert [row["id"] for row in active_after] == [TARGET_A_ID, TARGET_B_ID]


def test_auto_reprobe_time_budget_stops_before_the_next_probe(tmp_path: Path) -> None:
    row_a = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    row_b = _row(TARGET_B_ID, TARGET_B_URL, "Bkom")
    _write_state(tmp_path, pending=[row_a, row_b])
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    ticks = iter([0.0, 0.0, 10.0])
    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=fake_fetch,
        browser_fallback=False,
        time_budget_s=10.0,
        clock=ticks.__next__,
        target_ids=(TARGET_A_ID, TARGET_B_ID),
    )

    assert len(fetched) == 1
    assert result["probedCount"] == 1
    assert result["skippedTimeCount"] == 1
    by_id = _results_by_id(result["results"])
    skipped = [item for item in by_id.values() if item["reason"] == "time_budget"]
    assert len(skipped) == 1
    assert skipped[0]["action"] == "none"
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [skipped[0]["id"]]
    runtime_state = auto_reprobe.load_auto_reprobe_state(tmp_path)
    assert runtime_state["limits"]["timeBudgetSeconds"] == 10.0
    assert runtime_state["lastRun"]["skippedTimeCount"] == 1


def test_auto_reprobe_skips_recent_row_stamp_and_runtime_state_probe(
    tmp_path: Path,
) -> None:
    row_a = _row(
        TARGET_A_ID,
        TARGET_A_URL,
        "Thinking Ape",
        lastProbedAt="2026-12-18T20:00:00+00:00",
    )
    row_b = _row(TARGET_B_ID, TARGET_B_URL, "Bkom", lastProbedAt=OLD)
    row_c = _row(TARGET_C_ID, TARGET_C_URL, "Fuse", lastProbedAt=OLD)
    _write_state(tmp_path, pending=[row_a, row_b, row_c])
    save_json_atomic(
        auto_reprobe.auto_reprobe_state_path(tmp_path),
        {
            "schemaVersion": 1,
            "targets": {
                TARGET_C_ID: {
                    "probedAt": "2026-12-19T10:00:00+00:00",
                    "outcome": "failed",
                    "action": "kept_pending",
                    "reason": "probe_failed",
                    "jobs": 0,
                    "method": "",
                    "error": "timed out",
                    "httpStatus": None,
                }
            },
        },
    )
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=fake_fetch,
        browser_fallback=False,
        target_ids=(TARGET_A_ID, TARGET_B_ID, TARGET_C_ID),
    )

    assert fetched == [TARGET_B_URL]
    by_id = _results_by_id(result["results"])
    assert by_id[TARGET_A_ID]["reason"] == "probed_recently"
    assert by_id[TARGET_A_ID]["action"] == "none"
    assert by_id[TARGET_C_ID]["reason"] == "probed_recently"
    assert by_id[TARGET_C_ID]["action"] == "none"
    assert by_id[TARGET_B_ID]["action"] == "approved"
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [TARGET_A_ID, TARGET_C_ID]
    runtime_state = auto_reprobe.load_auto_reprobe_state(tmp_path)
    assert runtime_state["targets"][TARGET_C_ID]["probedAt"] == "2026-12-19T10:00:00+00:00"
    assert runtime_state["targets"][TARGET_B_ID]["action"] == "approved"


def test_auto_reprobe_keeps_pending_when_active_host_duplicate_exists(
    tmp_path: Path,
) -> None:
    active_row = {
        "id": "greenhouse:slug:athinkingape",
        "name": "Thinking Ape (Greenhouse)",
        "studio": "Thinking Ape",
        "adapter": "greenhouse",
        "slug": "athinkingape",
        "api_url": "https://boards-api.greenhouse.io/v1/boards/athinkingape/jobs",
        "listing_url": "https://athinkingape.com/careers/",
        "careersUrl": "https://athinkingape.com/careers/",
        "registryState": "active",
    }
    pending_row = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    _write_state(tmp_path, active=[active_row], pending=[pending_row])
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=fake_fetch,
        browser_fallback=False,
        target_ids=(TARGET_A_ID,),
    )

    assert fetched == [TARGET_A_URL]
    assert result["approvedCount"] == 0
    assert result["probedCount"] == 1
    outcome = result["results"][0]
    assert outcome["action"] == "kept_pending"
    assert outcome["reason"].startswith("duplicate_of_")
    active = load_json_array(tmp_path / "source-registry-active.json", [])
    assert [row["id"] for row in active] == [active_row["id"]]
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [TARGET_A_ID]
    assert pending[0]["probeEvidenceSource"] == "pending_reprobe"


def test_run_seed_sync_runs_auto_reprobe_after_pending_cleanup_migration(
    tmp_path: Path, monkeypatch: Any
) -> None:
    merged_row = _row(
        TARGET_A_ID,
        TARGET_A_URL,
        "Thinking Ape",
        weakSignal=True,
        jobsFound=0,
    )
    canonical_row = _row(
        "static:listing_url:https://athinkingape.com/jobs",
        "https://athinkingape.com/jobs",
        "Thinking Ape",
    )
    pending_row = _row(TARGET_B_ID, TARGET_B_URL, "Bkom")
    _write_state(tmp_path, pending=[merged_row, canonical_row, pending_row])
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    monkeypatch.setattr("src.source_discovery.web_search_fetch.fetch_text", fake_fetch)

    receipt = seed_sync.run_seed_sync(tmp_path, now_iso_fn=lambda: NOW)

    assert receipt["ok"] is True
    assert receipt["status"] == "applied"
    assert receipt["pendingCleanup"]["merge_rows"] == 1
    assert [entry["id"] for entry in receipt["mergedRows"]] == [TARGET_A_ID]
    assert receipt["autoReprobe"]["approvedCount"] == 1
    assert fetched == [TARGET_B_URL]
    auto_by_id = _results_by_id(receipt["autoReprobe"]["results"])
    assert auto_by_id[TARGET_A_ID]["outcome"] == "not_pending"
    assert auto_by_id[TARGET_A_ID]["reason"] == "already_tombstoned"
    assert auto_by_id[TARGET_B_ID]["action"] == "approved"
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [canonical_row["id"]]
    active = load_json_array(tmp_path / "source-registry-active.json", [])
    active_by_id = {row["id"]: row for row in active}
    assert TARGET_B_ID in active_by_id
    assert active_by_id[TARGET_B_ID]["registryState"] == "active"


def test_startup_seed_sync_runs_auto_reprobe_logs_and_records_metrics(
    tmp_path: Path, monkeypatch: Any
) -> None:
    _write_state(tmp_path, pending=[_row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")])
    _write_applied_markers(tmp_path)
    fetched: list[str] = []

    def fake_fetch(url: str, _timeout: int) -> str:
        fetched.append(url)
        return _JOB_CARDS_HTML

    monkeypatch.setattr("src.source_discovery.web_search_fetch.fetch_text", fake_fetch)
    events: list[tuple[str, str, dict[str, Any]]] = []
    services = SimpleNamespace(
        registry_service=None,
        registry_service_paths=None,
        registry_service_lock=threading.Lock(),
    )
    root_mod = SimpleNamespace(
        RUNTIME_CONFIG=SimpleNamespace(data_dir=tmp_path),
        now_iso=lambda: NOW,
        bridge_log=lambda level, message, **fields: events.append((level, message, fields)),
        ACTIVE_PATH=tmp_path / "source-registry-active.json",
        PENDING_PATH=tmp_path / "source-registry-pending.json",
        REJECTED_PATH=tmp_path / "source-registry-rejected.json",
        BRIDGE_SERVICES=services,
        RegistryService=RegistryService,
        RegistryPaths=RegistryPaths,
        DEFAULT_STUDIO_SOURCE_REGISTRY=[],
        normalize_manual_static_studio_fields=lambda row: row,
    )

    move_result = admin_task_runtime._run_startup_sqlite_authority_move(root_mod, tmp_path)  # noqa: SLF001
    result = admin_task_runtime._run_startup_seed_sync(root_mod, move_result)  # noqa: SLF001

    # P8 moves JSON authority to SQLite before startup seed sync, so the retired
    # JSON-only seed sync (and its auto-reprobe phase) is skipped.
    assert result["status"] == "skipped"
    assert result["errorCode"] == "unsupported_authority"
    assert "autoReprobe" not in result
    assert fetched == []
    assert any(
        level == "info" and message == "registry_sqlite_authority_moved"
        for level, message, _fields in events
    )
    assert any(
        level == "info" and message == "registry_seed_sync_startup_skipped"
        for level, message, _fields in events
    )
    assert not any(
        message == "registry_pending_reprobe_startup_recorded"
        for _level, message, _fields in events
    )
    fields = admin_task_runtime._startup_seed_sync_metric_fields(result)  # noqa: SLF001
    assert fields["reprobeProbed"] == 0
    assert fields["reprobeApproved"] == 0
    assert fields["reprobeRetired"] == 0
    assert fields["reprobeResults"] == []
    pending = load_json_array(tmp_path / "source-registry-pending.json", [])
    assert [row["id"] for row in pending] == [TARGET_A_ID]
    assert get_storage_store(tmp_path).get_authority_modes()["sourceRegistry"] == "sqlite"


def test_auto_reprobe_lock_failure_leaves_row_unchanged_and_reports_no_action(
    tmp_path: Path, monkeypatch: Any
) -> None:
    pending_row = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    _write_state(tmp_path, pending=[pending_row])

    class _FailLock:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            pass

        def __enter__(self) -> Any:
            raise TimeoutError("lock busy")

        def __exit__(self, *_args: Any) -> None:
            return None

    monkeypatch.setattr(auto_reprobe, "source_registry_write_lock", _FailLock)
    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=lambda _url, _timeout: _JOB_CARDS_HTML,
        browser_fallback=False,
        target_ids=(TARGET_A_ID,),
    )

    assert result["ok"] is False
    assert result["changed"] is False
    assert result["errorCode"] == "reprobe_write_failed"
    outcome = result["results"][0]
    assert outcome["outcome"] == "jobs_found"
    assert outcome["action"] == "none"
    assert outcome["reason"] == "storage_write_failed"
    assert load_json_array(tmp_path / "source-registry-pending.json", []) == [pending_row]
    assert load_json_array(tmp_path / "source-registry-active.json", []) == []


def test_auto_reprobe_reports_registry_change_when_runtime_state_save_fails(
    tmp_path: Path, monkeypatch: Any
) -> None:
    pending_row = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    _write_state(tmp_path, pending=[pending_row])
    real_save = auto_reprobe.save_json_atomic

    def fail_state_save(path: Path, payload: Any, **kwargs: Any) -> None:
        if Path(path).name == auto_reprobe.AUTO_REPROBE_STATE_FILENAME:
            raise OSError("state disk full")
        real_save(path, payload, **kwargs)

    monkeypatch.setattr(auto_reprobe, "save_json_atomic", fail_state_save)
    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=lambda _url, _timeout: _JOB_CARDS_HTML,
        browser_fallback=False,
        target_ids=(TARGET_A_ID,),
    )

    assert result["ok"] is False
    assert result["changed"] is True
    assert result["changedCount"] == 1
    assert result["errorCode"] == "runtime_state_save_failed"
    assert result["status"] == "applied"
    assert load_json_array(tmp_path / "source-registry-active.json", [])
    assert not auto_reprobe.auto_reprobe_state_path(tmp_path).exists()


def test_auto_reprobe_restores_backup_and_records_failure_when_save_fails(
    tmp_path: Path, monkeypatch: Any
) -> None:
    pending_row = _row(TARGET_A_ID, TARGET_A_URL, "Thinking Ape")
    _write_state(tmp_path, pending=[pending_row])
    before = _registry_bytes(tmp_path)

    def fail_save(*_args: Any) -> None:
        (tmp_path / "source-registry-pending.json").write_text("partial", encoding="utf-8")
        raise RuntimeError("disk full")

    monkeypatch.setattr(seed_sync, "save_registry_state_atomic", fail_save)
    result = auto_reprobe.run_pending_auto_reprobe(
        tmp_path,
        now_iso_fn=lambda: NOW,
        fetch_html=lambda _url, _timeout: _JOB_CARDS_HTML,
        browser_fallback=False,
        target_ids=(TARGET_A_ID,),
    )

    assert result["ok"] is False
    assert result["status"] == "failed"
    assert result["changed"] is False
    assert result["changedCount"] == 0
    assert result["errorCode"] == "reprobe_write_failed"
    assert "cannot save registry state" in result["error"]
    assert _registry_bytes(tmp_path) == before
    assert load_json_array(tmp_path / "source-registry-pending.json", []) == [pending_row]
    assert load_json_array(tmp_path / "source-registry-active.json", []) == []
    outcome = result["results"][0]
    assert outcome["outcome"] == "jobs_found"
    assert outcome["action"] == "none"
    assert outcome["reason"] == "storage_write_failed"
    runtime_state = auto_reprobe.load_auto_reprobe_state(tmp_path)
    assert runtime_state["lastRun"]["status"] == "failed"
    assert runtime_state["lastRun"]["errorCode"] == "reprobe_write_failed"


def test_auto_reprobe_backlog_excludes_fresh_rows_from_waiting() -> None:
    summary = auto_reprobe._summary_payload(  # noqa: SLF001
        results=[],
        counts={
            "targets": 17,
            "probed": 2,
            "approved": 0,
            "retired": 0,
            "keptPending": 2,
            "updatedPending": 2,
            "failed": 0,
            "skippedRecent": 4,
            "skippedLimit": 5,
            "skippedTime": 6,
            "notPending": 0,
        },
        changed=False,
        applied={},
        ok=True,
        error_code="",
        error="",
        state_path=Path("auto-reprobe-state.json"),
        backup_path="",
        verification=None,
    )

    assert summary["waiting"] == 11
    assert summary["doneThisRun"] == 2
    assert summary["estimatedRunsToClear"] == 6
    assert summary["backlog"] == {
        "waiting": 11,
        "doneThisRun": 2,
        "estimatedRunsToClear": 6,
    }


def test_startup_seed_sync_metrics_expose_auto_reprobe_summary() -> None:
    fields = admin_task_runtime._startup_seed_sync_metric_fields(  # noqa: SLF001
        {
            "status": "applied",
            "changed": True,
            "changedCount": 3,
            "addedActiveRows": ["a"],
            "retiredRows": ["b", "c"],
            "autoReprobe": {
                "status": "applied",
                "probedCount": 8,
                "approvedCount": 2,
                "retiredCount": 3,
                "keptPendingCount": 3,
                "failedCount": 1,
                "skippedRecentCount": 4,
                "skippedLimitCount": 5,
                "skippedTimeCount": 6,
                "results": [
                    {
                        "id": "target-a",
                        "outcome": "jobs_found",
                        "action": "approved",
                        "reason": "fresh_jobs",
                    }
                ],
                "statePath": "/data/source-registry-pending-reprobe-state.json",
            },
        }
    )

    assert fields["reprobeStatus"] == "applied"
    assert fields["reprobeProbed"] == 8
    assert fields["reprobeApproved"] == 2
    assert fields["reprobeRetired"] == 3
    assert fields["reprobeKeptPending"] == 3
    assert fields["reprobeFailed"] == 1
    assert fields["reprobeSkippedRecent"] == 4
    assert fields["reprobeSkippedLimit"] == 5
    assert fields["reprobeSkippedTime"] == 6
    assert fields["reprobeResults"][0]["reason"] == "fresh_jobs"
    assert fields["reprobeStatePath"].endswith("source-registry-pending-reprobe-state.json")
