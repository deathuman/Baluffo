from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any, cast

from src.bridge.task_launch_api import (
    TaskLaunchApi,
    TaskLaunchDeps,
    TaskLaunchPaths,
    TaskLaunchRuntime,
)
from src.shared.json_io import read_json
from src.storage import BaluffoStore, EvidenceArchiveStore, JobRuntimeStore, SourceRuntimeStore
from tests.helpers.mutation import append_and_return
from tests.helpers.temp_paths import workspace_tmpdir


def _task_launch_api(
    data_dir: Path,
    *,
    source_runtime_store: Any,
    job_runtime_store: Any | None = None,
    diagnostics: list[dict[str, Any]],
    save_json_atomic: Any | None = None,
) -> TaskLaunchApi:
    return TaskLaunchApi(
        runtime=TaskLaunchRuntime(root=data_dir, data_dir=data_dir),
        paths=TaskLaunchPaths(
            discovery_log=data_dir / "source-discovery.log",
            discovery_report=data_dir / "source-discovery-report.json",
            fetcher_log=data_dir / "jobs-fetcher.log",
            task_state=data_dir / "admin-task-state.json",
            jobs_fetch_report=data_dir / "jobs-fetch-report.json",
            jobs_fetch_tasks=data_dir / "jobs-fetch-tasks.json",
            approval_state=data_dir / "source-approval-state.json",
        ),
        deps=TaskLaunchDeps(
            now_iso=lambda: "2026-05-12T12:00:00+00:00",
            bridge_log=lambda *_args, **_kwargs: None,
            load_json_object=lambda _path, default: dict(default or {}),
            save_json_atomic=save_json_atomic or (lambda _path, _payload: None),
            task_state_lock=None,
            default_source_loaders=lambda: [],
            failed_source_names_from_latest_report=lambda _allowed: [],
            safe_int=lambda value, default, floor, ceil: max(
                floor, min(ceil, int(value or default))
            ),
            source_runtime_store=source_runtime_store,
            job_runtime_store=job_runtime_store,
            record_storage_diagnostic=lambda **fields: diagnostics.append(dict(fields)),
        ),
    )


def test_fetch_lifecycle_close_mirrors_source_runs() -> None:
    with workspace_tmpdir("task-launch-source-runs") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
            )
            finished: list[dict[str, Any]] = []
            report = {
                "runId": "fetch_1",
                "startedAt": "2026-05-12T11:00:00+00:00",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {"outputCount": 2, "failedSources": 0, "sourceCount": 1},
                "sources": [
                    {
                        "name": "Studio A",
                        "status": "ok",
                        "adapter": "static",
                        "fetchStrategy": "http",
                        "studio": "Studio A",
                        "fetchedCount": 3,
                        "keptCount": 2,
                        "durationMs": 120,
                    }
                ],
            }

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_1",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda run_id, task_type, **kwargs: append_and_return(
                    finished, {"runId": run_id, "taskType": task_type, **kwargs}, {}
                ),
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True
            assert runtime.source_runs(run_id="fetch_1")[0]["name"] == "Studio A"
            assert store.get_authority_modes()["sourceRuns"] == "sqlite"
            assert [row["code"] for row in diagnostics][-2:] == [
                "source_runs_projection_match",
                "fetch_report_compacted",
            ]
            assert finished[0]["terminal_reason"] == "completed"


def test_fetch_lifecycle_close_parity_reads_beyond_live_row_cap() -> None:
    with workspace_tmpdir("task-launch-source-runs-parity") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("sourceRuns", "shadow", reason="parity-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
                row_limit=500,
                batch_size=1000,
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
            )
            sources = [
                {
                    "name": f"Studio {index}",
                    "status": "ok",
                    "adapter": "static",
                    "fetchStrategy": "http",
                    "keptCount": index,
                }
                for index in range(501)
            ]
            report = {
                "runId": "fetch_parity",
                "startedAt": "2026-05-12T11:00:00+00:00",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {"sourceCount": 501, "outputCount": 501},
                "sources": sources,
            }

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_parity",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda *_args, **_kwargs: {},
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True
            assert len(runtime.source_runs(run_id="fetch_parity")) == 500
            assert (
                len(runtime.source_runs_for_parity(run_id="fetch_parity", expected_count=501))
                == 501
            )
            assert store.get_authority_modes()["sourceRuns"] == "shadow"
            assert diagnostics[-1]["code"] == "source_runs_projection_match"


def test_fetch_lifecycle_close_rolls_back_mismatch_after_live_cap() -> None:
    class PreloadedRuntime:
        def __init__(self, store: BaluffoStore, runtime: SourceRuntimeStore) -> None:
            self.store = store
            self._runtime = runtime

        def upsert_source_runs(self, **_kwargs: Any) -> int:
            return 0

        def source_runs_for_parity(
            self, *, run_id: str, expected_count: int
        ) -> list[dict[str, Any]]:
            return cast(
                list[dict[str, Any]],
                self._runtime.source_runs_for_parity(
                    run_id=run_id,
                    expected_count=expected_count,
                ),
            )

    with workspace_tmpdir("task-launch-source-runs-parity-mismatch") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("sourceRuns", "shadow", reason="parity-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
                row_limit=500,
                batch_size=1000,
            )
            sources = [
                {
                    "name": f"Studio {index}",
                    "status": "ok",
                    "adapter": "static",
                    "fetchStrategy": "http",
                    "keptCount": index,
                }
                for index in range(501)
            ]
            runtime.upsert_source_runs(run_id="fetch_parity_mismatch", rows=sources)
            sources[-1]["keptCount"] = 999
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: PreloadedRuntime(store, runtime),
                diagnostics=diagnostics,
            )
            report = {
                "runId": "fetch_parity_mismatch",
                "startedAt": "2026-05-12T11:00:00+00:00",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {"sourceCount": 501, "outputCount": 501},
                "sources": sources,
            }

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_parity_mismatch",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda *_args, **_kwargs: {},
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True
            assert store.get_authority_modes()["sourceRuns"] == "json"
            assert (
                len(
                    runtime.source_runs_for_parity(
                        run_id="fetch_parity_mismatch", expected_count=501
                    )
                )
                == 501
            )
            assert diagnostics[-1]["code"] == "source_runs_projection_mismatch"


def test_fetch_lifecycle_close_rolls_source_runs_back_on_shadow_failure() -> None:
    class FailingSourceRuntime:
        def __init__(self, store: BaluffoStore) -> None:
            self.store = store

        def upsert_source_runs(self, **_kwargs: Any) -> int:
            raise sqlite3.OperationalError("database is locked")

    with workspace_tmpdir("task-launch-source-runs-failure") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: FailingSourceRuntime(store),
                diagnostics=diagnostics,
            )
            report = {
                "runId": "fetch_1",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {"outputCount": 0},
                "sources": [{"name": "Studio A", "status": "ok"}],
            }

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_1",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda *_args, **_kwargs: {},
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True
            assert store.get_authority_modes()["sourceRuns"] == "json"
            assert diagnostics[-1]["code"] == "source_runs_shadow_write_failed"


def test_fetch_lifecycle_close_compacts_report_when_source_runs_are_authoritative() -> None:
    saved_reports: list[dict[str, Any]] = []

    def save_json_atomic(path: Path, payload: Any) -> None:
        saved_reports.append(dict(payload))
        path.write_text(json.dumps(payload), encoding="utf-8")

    with workspace_tmpdir("task-launch-source-runs-compact") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
                save_json_atomic=save_json_atomic,
            )
            report = {
                "runId": "fetch_compact_1",
                "startedAt": "2026-05-12T11:00:00+00:00",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {
                    "outputCount": 2,
                    "failedSources": 0,
                    "sourceCount": 1,
                    "currentRunMergedDedupKeys": ["dedup-a", "dedup-b"],
                    "currentRunKnownMirrorPairDedupKeys": ["mirror-a"],
                },
                "workItems": [
                    {
                        "id": "task-1",
                        "name": "Studio A",
                        "status": "ok",
                        "durationMs": 1200,
                        "heartbeatAt": "2026-05-12T11:01:59+00:00",
                        "progress": {"counts": {"running": 0, "elapsedMs": 1200}},
                    }
                ],
                "sourceFamilies": [
                    {
                        "name": "Studio A",
                        "status": "ok",
                        "adapter": "static",
                        "details": [{"url": "https://example.com/job/1"}],
                    }
                ],
                "sources": [
                    {
                        "name": "Studio A",
                        "status": "ok",
                        "adapter": "static",
                        "fetchStrategy": "static",
                        "studio": "Studio A",
                        "fetchedCount": 3,
                        "keptCount": 2,
                        "lowConfidenceDropped": 0,
                        "durationMs": 1200,
                        "loss": {"canonicalKept": 2},
                        "stageTimingsMs": {"listingFetch": 10},
                        "details": [{"url": "https://example.com/job/1"}],
                    }
                ],
            }

            (data_dir / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_compact_1",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda *_args, **_kwargs: {},
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True
            compact_report = saved_reports[-1]
            source = compact_report["sources"][0]
            # The artifact keeps a lean row; the archive and SQLite own the rest.
            assert "details" not in source
            assert "loss" not in source
            assert "stageTimingsMs" not in source
            assert source["name"] == "Studio A"
            assert source["keptCount"] == 2
            assert compact_report["sourceFamilies"] == []
            assert compact_report["workItems"] == [
                {"id": "task-1", "name": "Studio A", "status": "ok", "durationMs": 1200}
            ]
            assert "currentRunMergedDedupKeys" not in compact_report["summary"]
            assert "currentRunKnownMirrorPairDedupKeys" not in compact_report["summary"]
            archive_ref = compact_report["sourceRuns"]["sourceDetailsArchive"]
            assert archive_ref["path"].endswith("source-details.json.gz")
            assert compact_report["sourceRuns"]["rowCount"] == 1
            assert (data_dir / "evidence-archive-manifest.json").exists()
            stored_row = runtime.source_runs(run_id="fetch_compact_1")[0]
            assert stored_row["evidenceRefs"]["sourceDetailsArchive"]["path"] == archive_ref["path"]
            assert "details" not in stored_row
            # SQLite keeps the diagnostic fields the artifact intentionally drops.
            assert stored_row["loss"] == {"canonicalKept": 2}
            archived = EvidenceArchiveStore(data_dir).read_archive(archive_ref)
            assert archived["sources"][0]["details"][0]["url"] == "https://example.com/job/1"
            diagnostic = diagnostics[-1]
            assert diagnostic["code"] == "fetch_report_compacted"
            assert diagnostic["details"]["reportBytesAfter"] > 0
            assert (
                diagnostic["details"]["reportBytesAfter"]
                < diagnostic["details"]["reportBytesBefore"]
            )


def test_fetch_lifecycle_close_compacts_report_without_source_details() -> None:
    saved_reports: list[dict[str, Any]] = []

    def save_json_atomic(path: Path, payload: Any) -> None:
        saved_reports.append(dict(payload))
        path.write_text(json.dumps(payload), encoding="utf-8")

    with workspace_tmpdir("task-launch-source-runs-compact-no-details") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
                save_json_atomic=save_json_atomic,
            )
            report = {
                "runId": "fetch_compact_2",
                "startedAt": "2026-05-12T11:00:00+00:00",
                "finishedAt": "2026-05-12T11:02:00+00:00",
                "summary": {
                    "outputCount": 0,
                    "sourceCount": 1,
                    "currentRunMergedDedupKeys": ["dedup-a"],
                },
                "workItems": [
                    {
                        "id": "task-1",
                        "name": "Studio A",
                        "status": "ok",
                        "durationMs": 10,
                        "progress": {"counts": {"running": 0}},
                    }
                ],
                "sourceFamilies": [{"name": "Studio A", "adapter": "static", "status": "ok"}],
                "sources": [
                    {
                        "name": "Studio A",
                        "status": "ok",
                        "adapter": "static",
                        "keptCount": 0,
                        "fetchedCount": 0,
                        "details": [],
                    }
                ],
            }
            (data_dir / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")

            closed = api._close_fetch_lifecycle_from_report(  # noqa: SLF001
                run_id="fetch_compact_2",
                normalize_fetch_report_contract=lambda payload: payload,
                load_json_object=lambda _path, _default: report,
                finish_lifecycle_run=lambda *_args, **_kwargs: {},
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert closed is True, diagnostics
            compact_report = saved_reports[-1]
            assert compact_report["sourceFamilies"] == [
                {"name": "Studio A", "adapter": "static", "status": "ok"}
            ]
            assert compact_report["sources"] == [
                {
                    "name": "Studio A",
                    "status": "ok",
                    "adapter": "static",
                    "keptCount": 0,
                    "fetchedCount": 0,
                }
            ]
            assert compact_report["workItems"] == [
                {"id": "task-1", "name": "Studio A", "status": "ok", "durationMs": 10}
            ]
            assert "currentRunMergedDedupKeys" not in compact_report["summary"]
            assert "sourceDetailsArchive" not in compact_report["sourceRuns"]
            assert compact_report["sourceRuns"]["rowCount"] == 1
            stored_row = runtime.source_runs(run_id="fetch_compact_2")[0]
            assert stored_row["evidenceRefs"]["reportPath"].endswith("jobs-fetch-report.json")
            diagnostic = diagnostics[-1]
            assert diagnostic["code"] == "fetch_report_compacted"
            assert diagnostic["details"]["archivePath"] == ""
            assert diagnostic["details"]["reportBytesAfter"] > 0


def test_compact_report_payload_drops_duplicated_bulk_and_keeps_lean_rows() -> None:
    from src.bridge.task_launch_source_runs import _compact_report_payload

    details = [
        {"url": f"https://example.com/job/{index}", "title": "Level Designer " * 10}
        for index in range(50)
    ]
    report: dict[str, Any] = {
        "runId": "fetch_big_1",
        "summary": {
            "outputCount": 10,
            "currentRunMergedDedupKeys": ["dedup-key"] * 500,
            "currentRunKnownMirrorPairDedupKeys": ["mirror-key"] * 500,
        },
        "workItems": [
            {
                "id": f"task-{index}",
                "name": f"Studio {index}",
                "status": "ok",
                "durationMs": 10,
                "heartbeatAt": "2026-05-12T11:01:59+00:00",
                "progress": {"counts": {"running": 0, "elapsedMs": index}},
            }
            for index in range(50)
        ],
        "sourceFamilies": [
            {"name": f"Studio {index}", "adapter": "static", "details": details}
            for index in range(50)
        ],
        "sources": [
            {
                "name": f"Studio {index}",
                "status": "ok",
                "adapter": "static",
                "keptCount": 10,
                "loss": {"canonicalKept": 10},
                "details": details,
            }
            for index in range(50)
        ],
    }

    compact = _compact_report_payload(
        report, source_rows=report["sources"], archive_entry={"path": "archive.json.gz"}
    )
    before = len(json.dumps(report, separators=(",", ":")))
    after = len(json.dumps(compact, separators=(",", ":")))

    assert after * 10 < before
    assert compact["sourceFamilies"] == []
    assert all("details" not in row and "loss" not in row for row in compact["sources"])
    assert compact["sources"][0]["keptCount"] == 10
    assert all(
        "progress" not in item and "heartbeatAt" not in item for item in compact["workItems"]
    )
    assert "currentRunMergedDedupKeys" not in compact["summary"]
    assert "currentRunKnownMirrorPairDedupKeys" not in compact["summary"]


def _close_with_report(api: TaskLaunchApi, report: dict[str, Any], run_id: str) -> bool:
    return api._close_fetch_lifecycle_from_report(  # noqa: SLF001
        run_id=run_id,
        normalize_fetch_report_contract=lambda payload: payload,
        load_json_object=lambda _path, _default: report,
        finish_lifecycle_run=lambda *_args, **_kwargs: {},
        fail_lifecycle_run=lambda *_args, **_kwargs: {},
    )


def _detail_report(run_id: str) -> dict[str, Any]:
    return {
        "runId": run_id,
        "startedAt": "2026-05-12T11:00:00+00:00",
        "finishedAt": "2026-05-12T11:02:00+00:00",
        "summary": {"outputCount": 2, "failedSources": 0, "sourceCount": 1},
        "sourceFamilies": [
            {
                "name": "Studio A",
                "status": "ok",
                "adapter": "static",
                "details": [{"url": "https://example.com/job/1"}],
            },
            {"name": "wellfound", "status": "excluded", "adapter": "wellfound", "details": []},
        ],
        "sources": [
            {
                "name": "Studio A",
                "status": "ok",
                "adapter": "static",
                "keptCount": 2,
                "fetchedCount": 3,
                "loss": {"canonicalKept": 2},
                "stageTimingsMs": {"listingFetch": 10},
                "details": [{"url": "https://example.com/job/1"}],
            }
        ],
    }


def test_fetch_lifecycle_close_retry_keeps_rich_rows_and_archive_ref() -> None:
    writes: list[tuple[str, dict[str, Any]]] = []

    def save_json_atomic(path: Path, payload: Any) -> None:
        writes.append((path.name, dict(payload)))
        path.write_text(json.dumps(payload), encoding="utf-8")

    with workspace_tmpdir("task-launch-source-runs-retry") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
                save_json_atomic=save_json_atomic,
            )
            report = _detail_report("fetch_retry_1")
            (data_dir / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")

            assert _close_with_report(api, report, "fetch_retry_1") is True
            report_writes = [
                payload for name, payload in writes if name == "jobs-fetch-report.json"
            ]
            assert len(report_writes) == 1
            first_row = runtime.source_runs(run_id="fetch_retry_1")[0]
            archive_path = first_row["evidenceRefs"]["sourceDetailsArchive"]["path"]
            assert first_row["loss"] == {"canonicalKept": 2}
            assert first_row["stageTimingsMs"] == {"listingFetch": 10}

            # A watcher retry reads the compact export it just wrote; it must not
            # overwrite the rich SQLite projection with lean rows.
            assert _close_with_report(api, report_writes[0], "fetch_retry_1") is True
            retried_row = runtime.source_runs(run_id="fetch_retry_1")[0]
            assert retried_row["loss"] == {"canonicalKept": 2}
            assert retried_row["stageTimingsMs"] == {"listingFetch": 10}
            assert retried_row["evidenceRefs"]["sourceDetailsArchive"]["path"] == archive_path
            assert diagnostics[-1]["code"] == "source_runs_already_mirrored"
            assert len([name for name, _payload in writes if name == "jobs-fetch-report.json"]) == 1


def test_fetch_lifecycle_close_keeps_full_report_when_archive_fails(
    monkeypatch: Any,
) -> None:
    writes: list[tuple[str, dict[str, Any]]] = []

    def save_json_atomic(path: Path, payload: Any) -> None:
        writes.append((path.name, dict(payload)))
        path.write_text(json.dumps(payload), encoding="utf-8")

    def fail_archive(*_args: Any, **_kwargs: Any) -> Any:
        raise OSError("archive disk full")

    monkeypatch.setattr(
        "src.bridge.task_launch_source_runs._write_source_details_archive", fail_archive
    )

    with workspace_tmpdir("task-launch-source-runs-archive-fail") as data_dir:
        with BaluffoStore(data_dir) as store:
            store.set_authority_mode("jobsFeed", "json", reason="source-run-test")
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                diagnostics=diagnostics,
                save_json_atomic=save_json_atomic,
            )
            report = _detail_report("fetch_archive_fail")
            (data_dir / "jobs-fetch-report.json").write_text(json.dumps(report), encoding="utf-8")

            assert _close_with_report(api, report, "fetch_archive_fail") is True

            # No archive means no compaction: keep the full report and full rows.
            assert [name for name, _payload in writes if name == "jobs-fetch-report.json"] == []
            stored_row = runtime.source_runs(run_id="fetch_archive_fail")[0]
            assert stored_row["loss"] == {"canonicalKept": 2}
            assert stored_row["stageTimingsMs"] == {"listingFetch": 10}
            assert stored_row["details"] == [{"url": "https://example.com/job/1"}]
            codes = [row["code"] for row in diagnostics]
            assert "source_details_archive_failed" in codes
            assert "fetch_report_compacted" not in codes


def test_packaged_smoke_fetch_mode_exercises_source_run_closeout(monkeypatch: Any) -> None:
    monkeypatch.setenv("BALUFFO_PACKAGED_SMOKE_FETCH_MODE", "source-runs")
    saved_reports: list[dict[str, Any]] = []

    def save_json_atomic(path: Path, payload: Any) -> None:
        if path.name == "jobs-fetch-report.json":
            saved_reports.append(dict(payload))
        path.write_text("{}", encoding="utf-8")

    with workspace_tmpdir("task-launch-source-runs-smoke") as data_dir:
        with BaluffoStore(data_dir) as store:
            runtime = SourceRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            jobs_runtime = JobRuntimeStore(
                store,
                now_iso=lambda: "2026-05-12T12:00:00+00:00",
            )
            diagnostics: list[dict[str, Any]] = []
            finished: list[dict[str, Any]] = []
            api = _task_launch_api(
                data_dir,
                source_runtime_store=lambda: runtime,
                job_runtime_store=lambda: jobs_runtime,
                diagnostics=diagnostics,
                save_json_atomic=save_json_atomic,
            )

            result = api.start_fetcher_task(
                {"preset": "default", "quiet": True, "socialEnabled": False},
                normalize_fetch_report_contract=lambda payload: payload,
                run_background_script=lambda *_args, **_kwargs: (_ for _ in ()).throw(
                    AssertionError("smoke mode must not spawn the fetcher")
                ),
                save_json_atomic=save_json_atomic,
                schema_version=1,
                load_json_object=lambda _path, default: dict(default or {}),
                start_lifecycle_run=lambda **kwargs: kwargs,
                finish_lifecycle_run=lambda run_id, task_type, **kwargs: append_and_return(
                    finished, {"runId": run_id, "taskType": task_type, **kwargs}, {}
                ),
                fail_lifecycle_run=lambda *_args, **_kwargs: {},
            )

            assert result["started"] is True
            assert result["smokeMode"] == "source-runs"
            assert finished[0]["terminal_reason"] == "completed"
            compact_report = saved_reports[-1]
            archive_ref = compact_report["sourceRuns"]["sourceDetailsArchive"]
            assert archive_ref["path"].endswith("source-details.json.gz")
            stored_row = runtime.source_runs(run_id=str(result["runId"]))[0]
            assert "details" not in stored_row
            assert stored_row["evidenceRefs"]["sourceDetailsArchive"]["path"] == archive_ref["path"]
            archived = EvidenceArchiveStore(data_dir).read_archive(archive_ref)
            assert (
                archived["sources"][0]["details"][0]["url"]
                == "https://example.com/jobs/packaged-smoke"
            )
            assert store.get_authority_modes()["jobsFeed"] == "sqlite"
            assert jobs_runtime.current_rows()[0]["title"] == "Packaged Smoke Job"
            light_rows = read_json(data_dir / "jobs-unified-light.json", [])
            assert light_rows[0]["title"] == "Packaged Smoke Job"
            assert any(
                row.get("surface") == "jobsFeed"
                and row.get("code") == "jobs_feed_projection_match"
                and row.get("ok") is True
                for row in diagnostics
            )
