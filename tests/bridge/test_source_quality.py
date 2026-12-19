"""Read-only source quality scores: formula, persistence, exposure, and hooks."""

from __future__ import annotations

import json
import types
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from src.bridge.discovery_service import DiscoveryDeps, DiscoveryPaths, DiscoveryService
from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.registry_source_table import compact_registry_source_table_row
from src.bridge.routes.get_ops_status import _dashboard_health_sidecar_cache_key
from src.bridge.runtime_backup import RUNTIME_STATE_FILES
from src.bridge.source_quality import (
    SOURCE_QUALITY_FILENAME,
    SOURCE_QUALITY_FORMULA_VERSION,
    build_source_quality_summary,
    evaluate_source_quality,
    load_source_quality_payload,
    refresh_source_quality_scores,
    source_quality_band,
    write_source_quality_payload,
)
from src.shared.utils import parse_iso
from src.storage import BaluffoStore, JobRuntimeStore, SourceRuntimeStore
from tests.helpers.ops_api import make_ops_api
from tests.helpers.pipeline_service_factory import make_pipeline_service

NOW_ISO = "2026-12-19T12:00:00Z"
NOW_UTC = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
ROW_ID = "static:listing_url:https://example.test/jobs"
ROW_NAME = "Example Studio"


class _JsonAuthorityRuntime:
    def __init__(self) -> None:
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "json"},
        )


class _SqliteRuntime:
    def __init__(self, rows: dict[str, list[dict[str, Any]]]) -> None:
        self._rows = rows
        self.store = types.SimpleNamespace(
            get_authority_modes=lambda: {"sourceRegistry": "sqlite"},
        )

    def current_generation(self) -> str:
        return "quality-registry-test"

    def current_summary(self) -> dict[str, Any]:
        return {
            "generation": "quality-registry-test",
            "reason": "unit-test",
            "activeCount": len(self._rows.get("active") or []),
            "pendingCount": len(self._rows.get("pending") or []),
            "rejectedCount": len(self._rows.get("rejected") or []),
            "tombstoneCount": 0,
        }

    def table_rows_for_current_generation(
        self,
        *,
        buckets: list[str],
        limit_per_bucket: int,
        after_id_by_bucket: dict[str, str] | None = None,
    ) -> dict[str, list[dict[str, Any]]]:
        after_ids = dict(after_id_by_bucket or {})
        pages: dict[str, list[dict[str, Any]]] = {}
        for bucket in buckets:
            after = str(after_ids.get(bucket) or "").lower()
            rows = sorted(
                (row for row in self._rows.get(bucket) or []),
                key=lambda row: str(row.get("id") or ""),
            )
            pages[bucket] = [dict(row) for row in rows if str(row.get("id") or "").lower() > after][
                :limit_per_bucket
            ]
        return pages


def _active_row() -> dict[str, Any]:
    return {
        "id": ROW_ID,
        "name": ROW_NAME,
        "adapter": "static",
        "listing_url": "https://example.test/jobs",
        "registryState": "active",
    }


def _registry_service(
    tmp_path: Path, *, rows: dict[str, list[dict[str, Any]]], sqlite: bool
) -> RegistryService:
    paths = RegistryPaths(
        active=tmp_path / "source-registry-active.json",
        pending=tmp_path / "source-registry-pending.json",
        rejected=tmp_path / "source-registry-rejected.json",
    )
    for path, bucket in (
        (paths.active, "active"),
        (paths.pending, "pending"),
        (paths.rejected, "rejected"),
    ):
        path.write_text(json.dumps(rows.get(bucket) or []), encoding="utf-8")
    (tmp_path / "source-registry-tombstones.json").write_text("{}", encoding="utf-8")
    (tmp_path / "jobs-source-state.json").write_text(
        json.dumps(
            {
                "sources": {
                    ROW_ID: {
                        "name": ROW_NAME,
                        "lastStatus": "ok",
                        "lastKeptCount": 8,
                        "lastSuccessfulFetchAt": "2026-12-18T12:00:00Z",
                        "lastHttpStatus": 200,
                        "consecutiveZeroKept": 0,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    runtime_factory: Any = _SqliteRuntime if sqlite else _JsonAuthorityRuntime
    return RegistryService(
        paths=paths,
        default_active=[],
        normalize_manual_static=lambda row: row,
        runtime_store_factory=cast(Any, lambda: runtime_factory(rows))
        if sqlite
        else cast(Any, runtime_factory),
    )


def _write_quality_fixture(tmp_path: Path) -> None:
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {
                "runId": "fetch_quality_1",
                "startedAt": "2026-12-18T12:59:00Z",
                "finishedAt": "2026-12-18T13:00:00Z",
                "sources": [
                    {
                        "name": ROW_ID,
                        "status": "ok",
                        "fetchedCount": 12,
                        "keptCount": 8,
                        "deadListingPageCount": 0,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-unified-light.json").write_text(
        json.dumps(
            [
                {
                    "id": index,
                    "title": f"Job {index}",
                    "source": ROW_ID,
                    "sourceBundle": [{"source": ROW_ID, "sourceJobId": str(index)}],
                }
                for index in range(8)
            ]
        ),
        encoding="utf-8",
    )


def test_evaluate_source_quality_formula_bands_and_reason_order() -> None:
    healthy = evaluate_source_quality(
        {
            "hasFetchHistory": True,
            "lastKeptCount": 10,
            "lastStatus": "ok",
            "lastHttpStatus": 200,
            "lastSuccessAgeDays": 1,
            "recentRunCount": 5,
            "recentFailureCount": 0,
            "recentTimeoutCount": 0,
            "publishedRowCount": 10,
            "deadListingShare": 0,
        }
    )
    assert healthy["score"] == 100
    assert healthy["band"] == "good"
    assert healthy["reasons"] == []

    unproven = evaluate_source_quality({"hasFetchHistory": False})
    assert unproven["score"] == 68
    assert unproven["band"] == "watch"
    assert unproven["reasons"] == [
        "no successful fetch recorded (-12)",
        "no fetch history yet (-10)",
        "no rows in the published feed (-10)",
    ]

    weak = evaluate_source_quality(
        {
            "hasFetchHistory": True,
            "lastKeptCount": 0,
            "lastStatus": "ok",
            "lastHttpStatus": 200,
            "lastSuccessAgeDays": 1,
            "recentRunCount": 2,
            "zeroJobHttp200": True,
            "consecutiveZeroKept": 3,
            "publishedRowCount": 0,
        }
    )
    assert weak["score"] == 40
    assert weak["band"] == "weak"
    assert weak["reasons"][0] == "HTTP 200 with zero jobs (3 in a row) (-28)"
    assert weak["reasons"][1] == "last run kept 0 jobs (-22)"

    dead = evaluate_source_quality(
        {
            "hasFetchHistory": True,
            "lastKeptCount": 0,
            "lastStatus": "ok",
            "lastHttpStatus": 200,
            "lastSuccessAgeDays": 1,
            "recentRunCount": 1,
            "publishedRowCount": 0,
            "deadListingShare": 1.0,
            "latestDeadListing": True,
        }
    )
    assert dead["score"] == 18
    assert dead["band"] == "dead"
    assert any("dead listing share 100%" in reason for reason in dead["reasons"])

    assert [source_quality_band(score) for score in (75, 74, 55, 54, 30, 29)] == [
        "good",
        "watch",
        "watch",
        "weak",
        "weak",
        "dead",
    ]
    assert source_quality_band(90, dead_override=True) == "dead"
    summary = build_source_quality_summary(
        {
            "formulaVersion": SOURCE_QUALITY_FORMULA_VERSION,
            "computedAt": NOW_ISO,
            "sources": {
                "a": {"key": "a", "name": "A", "score": 80, "band": "good", "reasons": []},
                "b": {"key": "b", "name": "B", "score": 20, "band": "dead", "reasons": ["x"]},
            },
        }
    )
    assert summary["counts"]["good"] == 1
    assert summary["counts"]["dead"] == 1
    assert [row["id"] for row in summary["sources"]] == ["b", "a"]


def test_refresh_persists_scores_and_exposes_them_on_registry_rows(tmp_path: Path) -> None:
    _write_quality_fixture(tmp_path)
    state = {"active": [_active_row()], "pending": [], "rejected": []}

    payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state=state,
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )

    assert SOURCE_QUALITY_FILENAME in RUNTIME_STATE_FILES
    record = payload["sources"][ROW_ID]
    assert record["score"] == 100
    assert record["band"] == "good"
    assert record["computedAt"] == NOW_ISO
    assert load_source_quality_payload(tmp_path)["sources"][ROW_ID]["score"] == 100

    json_service = _registry_service(tmp_path, rows=state, sqlite=False)
    json_payload = json_service.get_compact_table_payload(buckets=["active"], limit_per_bucket=5)
    json_row = json_payload["sources"]["active"][0]
    assert json_row["qualityScore"] == 100
    assert json_row["qualityBand"] == "good"
    assert json_row["qualityLabel"] == "Quality 100 · good"
    assert (
        json_row["qualityTitle"] == "Source quality 100/100 (good) · Updated 2026-12-19T12:00:00Z"
    )
    assert json_row["qualityUpdatedAt"] == NOW_ISO

    sqlite_service = _registry_service(tmp_path, rows=state, sqlite=True)
    sqlite_payload = sqlite_service.get_compact_table_payload(
        buckets=["active"], limit_per_bucket=5
    )
    sqlite_row = sqlite_payload["sources"]["active"][0]
    assert sqlite_row["qualityScore"] == 100
    assert sqlite_row["qualityBand"] == "good"
    assert sqlite_row["qualityLabel"] == "Quality 100 · good"

    compact = compact_registry_source_table_row(
        {
            "id": "x",
            "qualityScore": 42,
            "qualityBand": "weak",
            "qualityLabel": "Quality 42 · weak",
            "qualityTitle": "Source quality 42/100 (weak): another (-10) · Updated 2026-12-19T12:00:00Z",
            "qualityReasons": ["some quality reason", "another (-10)"],
            "qualityUpdatedAt": NOW_ISO,
        }
    )
    assert compact["qualityScore"] == 42
    assert compact["qualityBand"] == "weak"
    assert compact["qualityLabel"] == "Quality 42 · weak"
    assert compact["qualityTitle"].startswith("Source quality 42/100")
    assert compact["qualityReasons"] == ["some quality reason", "another (-10)"]


def test_refresh_reads_sqlite_source_runs_and_published_duplicate_stats(
    tmp_path: Path, monkeypatch: Any
) -> None:
    row = _active_row()
    with BaluffoStore(tmp_path) as store:
        SourceRuntimeStore(store, now_iso=lambda: NOW_ISO).upsert_source_runs(
            run_id="fetch_sqlite_fail",
            rows=[
                {
                    "name": ROW_NAME,
                    "status": "error",
                    "error": "request timeout",
                    "startedAt": "2026-12-19T08:00:00Z",
                    "finishedAt": "2026-12-19T08:05:00Z",
                    "fetchedCount": 0,
                    "keptCount": 0,
                    "httpStatus": 200,
                    "details": [{"url": "https://example.test/job/1"}],
                }
            ],
        )
        JobRuntimeStore(store, now_iso=lambda: NOW_ISO).replace_feed(
            run_id="fetch_sqlite_fail",
            rows=[
                {
                    "id": 1,
                    "title": "Job 1",
                    "company": "Example",
                    "jobLink": "https://example.test/job/1",
                    "dedupKey": "shared-job",
                    "source": ROW_NAME,
                    "sourceJobId": "job-1",
                    "sourceBundle": [
                        {"source": ROW_NAME, "sourceJobId": "job-1"},
                        {"source": "Other Studio", "sourceJobId": "job-2"},
                    ],
                }
            ],
        )
        monkeypatch.setattr("src.bridge.storage_health.get_storage_store", lambda _data_dir: store)
        payload = refresh_source_quality_scores(
            data_dir=tmp_path,
            registry_state={"active": [row], "pending": [], "rejected": []},
            now_iso=lambda: NOW_ISO,
            now_utc=lambda: NOW_UTC,
        )

    record = payload["sources"][ROW_ID]
    inputs = record["inputs"]
    assert inputs["recentRunCount"] == 1
    assert inputs["recentFailureCount"] == 1
    assert inputs["recentTimeoutCount"] == 1
    assert inputs["lastHttpStatus"] == 200
    assert inputs["publishedRowCount"] == 1
    assert inputs["duplicateOrConflictShare"] == 1.0
    assert record["score"] < 100
    assert any("duplicate or conflict share 100%" in reason for reason in record["reasons"])


def test_refresh_state_only_flags_zero_job_http_200_and_past_jobs(tmp_path: Path) -> None:
    state_key = f"static_source::{ROW_ID}"
    (tmp_path / "jobs-source-state.json").write_text(
        json.dumps(
            {
                "sources": {
                    state_key: {
                        "name": ROW_NAME,
                        "lastStatus": "ok",
                        "lastKeptCount": 0,
                        "lastHttpStatus": 200,
                        "lastSuccessfulFetchAt": "2026-12-18T12:00:00Z",
                        "consecutiveZeroKept": 1,
                        "weakSignal": True,
                        "jobsFound": 4,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state={"active": [_active_row()], "pending": [], "rejected": []},
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )

    record = payload["sources"][ROW_ID]
    assert record["inputs"]["hasFetchHistory"] is True
    assert record["inputs"]["zeroJobHttp200"] is True
    assert record["inputs"]["pastJobsPage"] is True
    assert record["band"] == "weak"
    assert any("past-jobs page detected" in reason for reason in record["reasons"])


def test_refresh_ignores_excluded_state_row_yield_and_http_status(tmp_path: Path) -> None:
    state_key = f"static_source::{ROW_ID}"
    (tmp_path / "jobs-source-state.json").write_text(
        json.dumps(
            {
                "sources": {
                    state_key: {
                        "name": ROW_NAME,
                        "lastStatus": "excluded",
                        "lastKeptCount": 0,
                        "lastHttpStatus": 304,
                        "lastRunAt": "2026-12-19T11:00:00Z",
                        "lastCheckedAt": "2026-12-19T11:00:00Z",
                        "consecutiveZeroKept": 0,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state={"active": [_active_row()], "pending": [], "rejected": []},
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )

    record = payload["sources"][ROW_ID]
    reasons = " ".join(record["reasons"])
    assert record["inputs"]["hasFetchHistory"] is False
    assert record["inputs"]["lastHttpStatus"] == 0
    assert record["inputs"]["zeroJobHttp200"] is False
    assert record["inputs"]["latestDeadListing"] is False
    assert "last run kept 0 jobs" not in reasons


def test_refresh_reads_http_status_alias_and_explicit_weak_static_past_jobs(
    tmp_path: Path,
) -> None:
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {
                "runId": "fetch_http_alias",
                "startedAt": "2026-12-19T11:00:00Z",
                "finishedAt": "2026-12-19T11:05:00Z",
                "sources": [
                    {
                        "name": ROW_NAME,
                        "status": "ok",
                        "fetchedCount": 0,
                        "keptCount": 0,
                        "httpStatus": 200,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state={"active": [_active_row()], "pending": [], "rejected": []},
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )
    assert payload["sources"][ROW_ID]["inputs"]["lastHttpStatus"] == 200
    assert payload["sources"][ROW_ID]["inputs"]["zeroJobHttp200"] is True

    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {
                "runId": "fetch_http_missing",
                "startedAt": "2026-12-19T11:00:00Z",
                "finishedAt": "2026-12-19T11:05:00Z",
                "sources": [{"name": ROW_NAME, "status": "ok", "fetchedCount": 0, "keptCount": 0}],
            }
        ),
        encoding="utf-8",
    )
    missing_payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state={"active": [_active_row()], "pending": [], "rejected": []},
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )
    missing_record = missing_payload["sources"][ROW_ID]
    assert missing_record["inputs"]["lastHttpStatus"] == 0
    assert missing_record["inputs"]["zeroJobHttp200"] is False
    assert not any("HTTP 200" in reason for reason in missing_record["reasons"])

    weak_static_id = "static:listing_url:https://www.slitherine.com"
    weak_row = {
        "id": weak_static_id,
        "name": "Slitherine",
        "adapter": "static",
        "listing_url": "https://www.slitherine.com",
        "registryState": "active",
    }
    (tmp_path / "jobs-fetch-report.json").unlink()
    weak_payload = refresh_source_quality_scores(
        data_dir=tmp_path,
        registry_state={"active": [weak_row], "pending": [], "rejected": []},
        now_iso=lambda: NOW_ISO,
        now_utc=lambda: NOW_UTC,
    )
    assert weak_payload["sources"][weak_static_id]["inputs"]["pastJobsPage"] is True


def test_pipeline_terminal_runs_refresh_source_quality() -> None:
    calls: list[dict[str, Any]] = []

    def record_refresh(payload: dict[str, Any]) -> dict[str, Any]:
        calls.append(dict(payload))
        return {"sources": {}}

    service = make_pipeline_service(pipeline_source_quality_callback=record_refresh)
    for run_id, status in (("pipe_ok", "ok"), ("pipe_err", "error"), ("pipe_cancel", "canceled")):
        service._status.update(
            {"runId": run_id, "startedAt": "2026-12-19T10:00:00Z", "active": True}
        )
        service._set_completed(status=status, final_output_count=2)

    assert [call["runId"] for call in calls] == ["pipe_ok", "pipe_err", "pipe_cancel"]
    assert [call["status"] for call in calls] == ["completed", "error", "canceled"]

    broken = make_pipeline_service(
        pipeline_source_quality_callback=lambda _payload: (_ for _ in ()).throw(
            RuntimeError("quality unavailable")
        )
    )
    broken._status.update(
        {"runId": "pipe_broken", "startedAt": "2026-12-19T10:00:00Z", "active": True}
    )
    broken._set_completed(status="ok", final_output_count=1)


def test_discovery_refreshes_source_quality_after_completion_sync_and_on_cancel(
    tmp_path: Path, monkeypatch: Any
) -> None:
    calls: list[str] = []
    report_path = tmp_path / "source-discovery-report.json"
    report_path.write_text(json.dumps({"runId": "disc_1", "status": "running"}), encoding="utf-8")
    service = DiscoveryService(
        paths=DiscoveryPaths(
            report=report_path,
            candidates=tmp_path / "source-discovery-candidates.json",
            pending=tmp_path / "source-registry-pending.json",
            tombstones=tmp_path / "source-registry-tombstones.json",
            log=tmp_path / "source-discovery.log",
            settings=tmp_path / "source-discovery-config.json",
            approval_state=tmp_path / "source-approval-state.json",
        ),
        deps=DiscoveryDeps(
            schema_version=1,
            now_iso=lambda: NOW_ISO,
            now_utc=lambda: NOW_UTC,
            parse_iso=parse_iso,
            pid_is_running=lambda _pid: False,
            bridge_log=lambda *_args, **_kwargs: None,
            load_json_object=lambda _path, default: dict(default),
            save_json_atomic=lambda path, payload: (
                Path(path).write_text(json.dumps(payload), encoding="utf-8") or None
            ),
            run_background_script=lambda *_args, **_kwargs: 0,
            append_run_history=lambda payload: payload,
            upsert_run_history=lambda payload, **_kwargs: payload,
            prune_started_rows_for_type=lambda *_args, **_kwargs: None,
            clear_task_state=lambda _task_type: None,
            normalize_discovery_report_contract=lambda payload: payload,
            load_state=lambda: {"active": [], "pending": [], "rejected": []},
            persist_state_and_auto_sync=lambda state, **_kwargs: state,
            load_sync_runtime_state=lambda: {},
            maybe_trigger_auto_sync_push=lambda _reason: False,
            mark_discovery_sync_finished=lambda _finished_at: None,
            get_lifecycle_row=lambda *_args, **_kwargs: None,
            refresh_source_quality=lambda: calls.append("refresh"),
        ),
    )
    monkeypatch.setattr(
        service,
        "_wait_for_discovery_watch_report",
        lambda **_kwargs: {
            "runId": "disc_1",
            "finishedAt": "2026-12-19T11:05:00Z",
            "summary": {"queuedCandidateCount": 0},
        },
    )
    monkeypatch.setattr(
        service,
        "_handle_discovery_completion_auto_sync",
        lambda **_kwargs: calls.append("auto_sync"),
    )

    service.watch_discovery_run_for_auto_sync(
        run_id="disc_1", pid=123, started_at="2026-12-19T11:00:00Z"
    )
    service._cancel_discovery_run(
        run_id="disc_2", finished_at="2026-12-19T11:10:00Z", reason="user_abort"
    )

    assert calls == ["auto_sync", "refresh", "refresh"]


def test_ops_health_and_dashboard_summary_include_source_quality(tmp_path: Path) -> None:
    write_source_quality_payload(
        tmp_path,
        {
            "schemaVersion": 1,
            "formulaVersion": SOURCE_QUALITY_FORMULA_VERSION,
            "computedAt": NOW_ISO,
            "sources": {
                ROW_ID: {
                    "key": ROW_ID,
                    "name": ROW_NAME,
                    "score": 82,
                    "band": "watch",
                    "reasons": ["HTTP 200 with zero jobs (-18)"],
                    "computedAt": NOW_ISO,
                }
            },
        },
    )
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {
                "runId": "fetch_health",
                "startedAt": "2026-12-19T11:00:00Z",
                "finishedAt": "2026-12-19T11:05:00Z",
                "sources": [],
                "summary": {},
            }
        ),
        encoding="utf-8",
    )
    api = make_ops_api(tmp_path)

    health = api.compute_ops_health()
    dashboard = api.compute_ops_dashboard_health()
    summary = api.compute_ops_dashboard_health_summary()

    assert health["sourceQuality"]["counts"]["watch"] == 1
    assert dashboard["kpis"]["sourceQuality"]["sources"][0]["score"] == 82
    assert dashboard["sourceQuality"]["formulaVersion"] == SOURCE_QUALITY_FORMULA_VERSION
    assert summary["kpis"]["sourceQuality"]["counts"]["watch"] == 1
    assert summary["sourceQuality"]["totalSources"] == 1

    cache_api = types.SimpleNamespace(
        DISCOVERY_REPORT_PATH=tmp_path / "source-discovery-report.json",
        JOBS_FETCH_REPORT_PATH=tmp_path / "jobs-fetch-report.json",
    )
    before = _dashboard_health_sidecar_cache_key(cache_api)
    write_source_quality_payload(
        tmp_path,
        {
            "schemaVersion": 1,
            "formulaVersion": SOURCE_QUALITY_FORMULA_VERSION,
            "computedAt": NOW_ISO,
            "sources": {
                ROW_ID: {
                    "key": ROW_ID,
                    "name": ROW_NAME,
                    "score": 50,
                    "band": "weak",
                    "reasons": ["past-jobs page detected (-15)"],
                    "computedAt": NOW_ISO,
                }
            },
        },
    )
    after = _dashboard_health_sidecar_cache_key(cache_api)
    assert before != after
