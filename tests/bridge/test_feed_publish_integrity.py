"""Post-publish jobs feed count assertion across publish paths."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import src.bridge.task_launch_jobs_feed as feed_module
from src.bridge.fetch_report_summary import (
    load_fetch_report_summary_artifact,
    persist_fetch_report_lifecycle_reconciliation,
)
from src.bridge.task_launch_jobs_feed import (
    JobsFeedContext,
    _assert_jobs_feed_publish_integrity,
    export_jobs_feed_from_sqlite,
    flush_scheduled_jobs_feed_export,
    project_jobs_feed_for_pipeline,
    schedule_jobs_feed_export,
)
from src.jobs.feed_publish_integrity import (
    FEED_PUBLISH_MISMATCH_CODE,
    FEED_PUBLISH_MISMATCH_EVENT,
    check_jobs_feed_publish_integrity,
)
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.pipeline_store_shapes import make_store_row


def _ctx(
    data_dir: Path, diagnostics: list[dict[str, Any]], logs: list[dict[str, Any]]
) -> JobsFeedContext:
    return JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=lambda: "2026-12-24T00:00:00+00:00",
        bridge_log=lambda level, event, **fields: logs.append(
            {"level": level, "event": event, **fields}
        ),
        save_json_atomic=lambda _path, _payload: None,
        record_storage_diagnostic=lambda **fields: diagnostics.append(fields),
    )


def _seed_runtime(data_dir: Path, count: int, request: Any) -> JobRuntimeStore:
    rows = [
        make_store_row(f"availability_integrity_{index:04d}", index=index)
        for index in range(1, count + 1)
    ]
    store = BaluffoStore(data_dir)
    request.addfinalizer(store.close)
    store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
    runtime = JobRuntimeStore(store)
    runtime.replace_feed(run_id="seed", rows=rows)
    return runtime


def test_export_asserts_equal_counts_and_records_no_mismatch(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)

    exported = export_jobs_feed_from_sqlite(ctx, runtime, jobs_fetch_report=ctx.jobs_fetch_report)

    assert exported is True
    assert len(read_json(data_dir / "jobs-unified.json", [])) == 2
    assert [item["code"] for item in diagnostics] == ["jobs_feed_sqlite_export_written"]
    assert logs == []


def test_export_logs_three_counts_when_state_count_differs(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    runtime.store.write(
        lambda conn: conn.execute("UPDATE job_feed_state SET row_count = 1 WHERE id = 1"),
        operation="test-tamper-state-count",
    )
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)

    exported = export_jobs_feed_from_sqlite(ctx, runtime, jobs_fetch_report=ctx.jobs_fetch_report)

    assert exported is True
    assert len(read_json(data_dir / "jobs-unified.json", [])) == 2
    mismatch = [item for item in diagnostics if item["code"] == FEED_PUBLISH_MISMATCH_CODE]
    assert len(mismatch) == 1
    assert mismatch[0]["surface"] == "jobsFeed"
    assert mismatch[0]["ok"] is False
    details = mismatch[0]["details"]
    assert details["feedRowCount"] == 2
    assert details["dbRowCount"] == 2
    assert details["feedStateRowCount"] == 1
    assert "feed rows=2" in mismatch[0]["message"]
    assert "DB published rows=2" in mismatch[0]["message"]
    assert "feed state rows=1" in mismatch[0]["message"]
    warning = [item for item in logs if item["event"] == FEED_PUBLISH_MISMATCH_EVENT]
    assert len(warning) == 1
    assert warning[0]["level"] == "warning"
    assert warning[0]["feedRowCount"] == 2
    assert warning[0]["dbRowCount"] == 2
    assert warning[0]["feedStateRowCount"] == 1


def test_integrity_check_reports_feed_db_and_state_counts(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    feed_path = data_dir / "jobs-unified.json"
    write_atomic_if_changed(feed_path, '[{"availabilityId":"availability_only_one"}]')

    integrity = check_jobs_feed_publish_integrity(
        data_dir=data_dir,
        feed_path=feed_path,
        runtime_store=runtime,
    )
    direct = check_jobs_feed_publish_integrity(
        data_dir=data_dir,
        feed_path=feed_path,
    )

    for result in (integrity, direct):
        assert result.checked is True
        assert result.mismatch is True
        assert result.feed_count == 1
        assert result.db_count == 2
        assert result.state_count == 2
        assert "feed rows=1, DB published rows=2, feed state rows=2" in result.message()


def _write_lifecycle_and_tombstones(
    data_dir: Path,
    lifecycle_rows: dict[str, dict[str, Any]],
    tombstone_rows: dict[str, dict[str, Any]],
) -> None:
    write_atomic_if_changed(
        data_dir / "jobs-lifecycle-state.json",
        '{"schemaVersion":"3","updatedAt":"2026-12-24T00:00:00Z","jobs":'
        + json.dumps(lifecycle_rows)
        + "}",
    )
    write_atomic_if_changed(
        data_dir / "jobs-availability-tombstones.json",
        '{"schemaVersion":1,"updatedAt":"2026-12-24T00:00:00Z","rows":'
        + json.dumps(tombstone_rows)
        + "}",
    )


def test_publish_integrity_reports_lifecycle_tombstone_counts(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    feed_path = data_dir / "jobs-unified.json"
    write_atomic_if_changed(
        feed_path,
        '[{"availabilityId":"availability_integrity_0001"},'
        '{"availabilityId":"availability_integrity_0002"}]',
    )
    archived_row = make_store_row("availability_archived", index=99)
    _write_lifecycle_and_tombstones(
        data_dir,
        {
            "availability:availability_missing": {
                "status": "likely_removed",
                "availabilityId": "availability_missing",
            },
            "availability:availability_archived": {
                "status": "archived",
                "availabilityId": "availability_archived",
            },
        },
        {
            "availability_archived": {
                "canonicalRow": archived_row,
                "retiredAt": "2026-12-24T00:00:00Z",
                "reason": "direct_unavailable",
            }
        },
    )

    integrity = check_jobs_feed_publish_integrity(
        data_dir=data_dir, feed_path=feed_path, runtime_store=runtime
    )

    assert integrity.ok is False
    assert integrity.feed_count == integrity.db_count == integrity.state_count == 2
    reconciliation = integrity.lifecycle_reconciliation
    assert reconciliation.likely_removed_without_tombstone == 1
    assert reconciliation.active_missing_from_db == 0
    assert reconciliation.archived_with_tombstone == 1
    assert "likely_removed without tombstone=1" in integrity.message()
    summary = integrity.summary()
    assert summary["lifecycleReconciliation"]["likelyRemovedWithoutTombstone"] == 1
    assert summary["lifecycleReconciliation"]["activeMissingFromDb"] == 0
    assert summary["lifecycleReconciliation"]["archivedWithTombstone"] == 1


def test_publish_integrity_reconciliation_counts_zero_when_repaired(
    tmp_path: Path, request: Any
) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    feed_path = data_dir / "jobs-unified.json"
    write_atomic_if_changed(
        feed_path,
        '[{"availabilityId":"availability_integrity_0001"},'
        '{"availabilityId":"availability_integrity_0002"}]',
    )
    closed_row = make_store_row("availability_closed", index=98)
    _write_lifecycle_and_tombstones(
        data_dir,
        {
            "availability:availability_integrity_0001": {
                "status": "active",
                "availabilityId": "availability_integrity_0001",
            },
            "availability:availability_integrity_0002": {
                "status": "active",
                "availabilityId": "availability_integrity_0002",
            },
            "availability:availability_closed": {
                "status": "likely_removed",
                "availabilityId": "availability_closed",
            },
            "availability:availability_archived": {
                "status": "archived",
                "availabilityId": "availability_archived",
            },
        },
        {
            "availability_closed": {
                "canonicalRow": closed_row,
                "retiredAt": "2026-12-24T00:00:00Z",
                "reason": "source_absent",
            }
        },
    )

    integrity = check_jobs_feed_publish_integrity(
        data_dir=data_dir, feed_path=feed_path, runtime_store=runtime
    )

    assert integrity.ok is True
    assert integrity.summary()["lifecycleReconciliation"] == {
        "checked": True,
        "ok": True,
        "message": "",
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 0,
        "reason": "",
    }


def test_persist_fetch_report_lifecycle_reconciliation_updates_report_and_summary(
    tmp_path: Path,
) -> None:
    report_path = tmp_path / "jobs-fetch-report.json"
    write_atomic_if_changed(
        report_path,
        '{"runId":"fetch_1","finishedAt":"2026-12-24T00:00:00Z",'
        '"summary":{"outputCount":1},"sources":[]}',
    )
    result = {
        "publishIntegrity": {
            "checked": True,
            "ok": True,
            "lifecycleReconciliation": {
                "checked": True,
                "ok": True,
                "likelyRemovedWithoutTombstone": 0,
                "activeMissingFromDb": 0,
                "archivedWithTombstone": 0,
                "reason": "",
            },
        }
    }

    persisted = persist_fetch_report_lifecycle_reconciliation(
        report_path, fetch_run_id="fetch_1", result=result
    )
    wrong_run = persist_fetch_report_lifecycle_reconciliation(
        report_path, fetch_run_id="fetch_other", result=result
    )

    assert persisted is True
    assert wrong_run is False
    report = read_json(report_path, {})
    assert report["lifecycleReconciliation"] == {
        "checked": True,
        "ok": True,
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 0,
        "reason": "",
    }
    summary = load_fetch_report_summary_artifact(report_path)
    assert summary["lifecycleReconciliation"] == report["lifecycleReconciliation"]


def test_fetch_report_normalizer_preserves_lifecycle_reconciliation() -> None:
    from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload

    normalized = normalize_fetch_report_payload(
        {
            "runId": "fetch_norm",
            "lifecycleReconciliation": {
                "checked": True,
                "ok": True,
                "likelyRemovedWithoutTombstone": 0,
                "activeMissingFromDb": 0,
                "archivedWithTombstone": 0,
            },
        }
    )
    assert normalized["lifecycleReconciliation"] == {
        "checked": True,
        "ok": True,
        "likelyRemovedWithoutTombstone": 0,
        "activeMissingFromDb": 0,
        "archivedWithTombstone": 0,
        "overdueOutsideDbWithTombstone": 0,
        "reason": "",
    }
    assert "lifecycleReconciliation" not in normalize_fetch_report_payload({"runId": "fetch_plain"})


def test_unchanged_publish_path_still_asserts_counts(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)
    assert export_jobs_feed_from_sqlite(ctx, runtime, jobs_fetch_report=ctx.jobs_fetch_report)
    diagnostics.clear()
    logs.clear()
    runtime.store.write(
        lambda conn: conn.execute("UPDATE job_feed_state SET row_count = 1 WHERE id = 1"),
        operation="test-tamper-state-count",
    )

    result = project_jobs_feed_for_pipeline(ctx, {"runId": "fetch_jobs_2"})

    assert result["ok"] is True
    assert result["status"] == "unchanged"
    assert result["publishIntegrity"]["ok"] is False
    assert result["publishIntegrity"]["feedRowCount"] == 2
    assert result["publishIntegrity"]["dbRowCount"] == 2
    assert result["publishIntegrity"]["feedStateRowCount"] == 1
    assert [item["code"] for item in diagnostics] == [
        "jobs_feed_content_unchanged",
        FEED_PUBLISH_MISMATCH_CODE,
    ]
    assert any(item["event"] == FEED_PUBLISH_MISMATCH_EVENT for item in logs)


def test_deferred_export_worker_reports_failed_export_and_mismatch(
    tmp_path: Path, monkeypatch: Any, request: Any
) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    write_atomic_if_changed(data_dir / "jobs-unified.json", '[{"availabilityId":"stale"}]')
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)
    monkeypatch.setattr(feed_module, "export_jobs_feed_from_sqlite", lambda *_a, **_k: False)

    schedule_jobs_feed_export(ctx, runtime, generation=runtime.current_generation())
    assert flush_scheduled_jobs_feed_export(data_dir, timeout_s=5.0) is True

    assert any(item["event"] == "jobs_feed_export_coalesced_failed" for item in logs)
    mismatch = [item for item in diagnostics if item["code"] == FEED_PUBLISH_MISMATCH_CODE]
    assert len(mismatch) == 1
    assert mismatch[0]["details"]["feedRowCount"] == 1
    assert mismatch[0]["details"]["dbRowCount"] == 2
    assert mismatch[0]["details"]["feedStateRowCount"] == 2


def test_assertion_helper_is_noop_when_no_sqlite_generation_exists(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)
    write_atomic_if_changed(data_dir / "jobs-unified.json", '[{"availabilityId":"a"}]')

    integrity = _assert_jobs_feed_publish_integrity(ctx, None)

    assert integrity.checked is False
    assert integrity.mismatch is False
    assert diagnostics == []
    assert logs == []


def test_sqlite_authority_without_a_generation_fails_loudly(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    store = BaluffoStore(data_dir)
    request.addfinalizer(store.close)
    store.set_authority_mode("jobsFeed", "sqlite", reason="test-seed")
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)
    write_atomic_if_changed(data_dir / "jobs-unified.json", '[{"availabilityId":"a"}]')

    integrity = _assert_jobs_feed_publish_integrity(ctx, None)

    assert integrity.checked is True
    assert integrity.mismatch is True
    assert integrity.feed_count == 1
    assert integrity.db_count == 0
    assert integrity.state_count == 0
    assert "feed rows=1, DB published rows=0, feed state rows=0" in integrity.message()
    mismatch = [item for item in diagnostics if item["code"] == FEED_PUBLISH_MISMATCH_CODE]
    assert len(mismatch) == 1
    assert mismatch[0]["details"]["feedStateRowCount"] == 0
    assert any(item["event"] == FEED_PUBLISH_MISMATCH_EVENT for item in logs)


def test_json_authority_without_a_generation_stays_quiet(tmp_path: Path, request: Any) -> None:
    data_dir = tmp_path / "data"
    store = BaluffoStore(data_dir)
    request.addfinalizer(store.close)
    store.set_authority_mode("jobsFeed", "json", reason="test-seed")
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)
    write_atomic_if_changed(data_dir / "jobs-unified.json", '[{"availabilityId":"a"}]')

    integrity = _assert_jobs_feed_publish_integrity(ctx, None)

    assert integrity.checked is False
    assert integrity.mismatch is False
    assert diagnostics == []
    assert logs == []


def test_deferred_export_worker_reports_exception_and_mismatch(
    tmp_path: Path, monkeypatch: Any, request: Any
) -> None:
    data_dir = tmp_path / "data"
    runtime = _seed_runtime(data_dir, 2, request)
    write_atomic_if_changed(data_dir / "jobs-unified.json", '[{"availabilityId":"stale"}]')
    diagnostics: list[dict[str, Any]] = []
    logs: list[dict[str, Any]] = []
    ctx = _ctx(data_dir, diagnostics, logs)

    def fail_export(*_args: Any, **_kwargs: Any) -> bool:
        raise RuntimeError("export exploded")

    monkeypatch.setattr(feed_module, "export_jobs_feed_from_sqlite", fail_export)
    schedule_jobs_feed_export(ctx, runtime, generation=runtime.current_generation())
    assert flush_scheduled_jobs_feed_export(data_dir, timeout_s=5.0) is True

    failed = [item for item in logs if item["event"] == "jobs_feed_export_coalesced_failed"]
    assert len(failed) == 1
    assert failed[0]["error"] == "export exploded"
    mismatch = [item for item in diagnostics if item["code"] == FEED_PUBLISH_MISMATCH_CODE]
    assert len(mismatch) == 1
    assert mismatch[0]["details"]["feedRowCount"] == 1
    assert mismatch[0]["details"]["dbRowCount"] == 2
    assert mismatch[0]["details"]["feedStateRowCount"] == 2
