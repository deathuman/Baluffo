import json
import os

from src import admin_bridge
from src.bridge.fetch_report_summary import (
    fetch_report_last_completed_summary_path,
    write_fetch_report_summary_artifact,
)


def test_fetch_kpis_summary_exposes_bounded_source_outcome(admin_bridge_entrypoint_root):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {
            "runId": "fetch_source_outcome_1",
            "sourceHealth": {
                "totalSources": 2544,
                "failedSources": 481,
                "excludedSources": 5,
                "zeroKeptSources": 2055,
                "zeroKeptNeedsReviewSources": 1940,
                "browserFallbackRecommendedSources": 206,
                "providerChildFailureCount": 1,
                "topFailureBuckets": [{"key": "site_changed", "count": 226}],
                "sourcesNeedingAttention": [{"name": "large-row"}],
            },
        },
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert payload["kpis"]["sourceOutcomeSummary"] == {
        "totalSources": 2544,
        "failedSources": 481,
        "excludedSources": 5,
        "zeroKeptSources": 2055,
        "zeroKeptNeedsReviewSources": 1940,
        "browserFallbackRecommendedSources": 206,
        "providerChildFailureCount": 1,
    }


def test_fetch_kpis_keep_last_completed_source_outcome_for_a_new_active_task(
    admin_bridge_entrypoint_root,
):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {
            "runId": "fetch_old",
            "status": "ok",
            "finishedAt": "2026-07-02T10:05:00Z",
            "sourceHealth": {
                "totalSources": 9,
                "failedSources": 8,
                "browserFallbackEnvironmentBlockedSources": 3,
            },
            "runtime": {
                "browserFallbackHealth": {"ok": False},
                "browserFallbackEnvironmentBlocked": True,
                "browserFallbackEnvironmentBlockedSources": 3,
                "browserFallbackQueueCount": 4,
            },
        },
    )
    task_path = admin_bridge.JOBS_FETCH_TASKS_PATH
    admin_bridge.save_json_atomic(
        task_path,
        {
            "taskType": "fetch",
            "runId": "fetch_new",
            "startedAt": "2026-07-02T10:10:00Z",
            "status": "running",
            "active": True,
            "taskProgress": {"active": True, "phaseKey": "initializing_runtime", "counts": {}},
        },
    )
    task_mtime_ns = task_path.stat().st_mtime_ns
    # Touching the stale sidecar later must not make it describe the new run.
    os.utime(summary_path, ns=(task_mtime_ns + 1_000_000, task_mtime_ns + 1_000_000))

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    kpis = payload["kpis"]
    assert kpis["sourceOutcomeSummary"] == {
        "totalSources": 9,
        "failedSources": 8,
        "browserFallbackEnvironmentBlockedSources": 3,
    }
    assert "browserFallbackHealth" not in kpis
    assert "browserFallbackEnvironmentBlocked" not in kpis
    assert "browserFallbackEnvironmentBlockedSources" not in kpis
    assert "browserFallbackQueuePages" not in kpis
    assert "browserFallbackDemand" not in kpis
    assert not any(row.get("id") == "browser_fallback_health" for row in payload["alerts"])


def test_last_completed_summary_sidecar_keeps_card_fields_through_an_active_fetch(
    admin_bridge_entrypoint_root,
):
    report_path = admin_bridge.JOBS_FETCH_REPORT_PATH
    snapshot_path = fetch_report_last_completed_summary_path(report_path)
    terminal_report = {
        "runId": "fetch_done",
        "status": "ok",
        "startedAt": "2026-07-02T09:00:00Z",
        "finishedAt": "2026-07-02T09:30:00Z",
        "sourceHealth": {
            "totalSources": 1168,
            "failedSources": 95,
            "hardFailedSources": 93,
            "retryableHardFailedSources": 91,
            "zeroJobsKeptSources": 28,
            "skippedOrExcludedSources": 654,
            "zeroKeptNeedsReviewSources": 330,
            "zeroKeptNeedsReviewNonFailedSources": 330,
            "browserFallbackRecommendedSources": 5,
            "browserFallbackAttemptedSources": 64,
            "browserFallbackFailedSources": 0,
            "browserFallbackEnvironmentBlockedSources": 3,
            "topFailureBuckets": [{"key": "dead_listing_page", "count": 58}],
            "sourcesNeedingAttention": [{"name": "large-row"}],
        },
        "runtime": {
            "browserFallbackDemand": {
                "attempts": 64,
                "refused": 0,
                "pages": 64,
                "servedWithHtml": 62,
                "servedEmpty": 2,
                "servedEmptyEnvironment": 0,
                "servedEmptyPage": 2,
            },
            "browserFallbackHealth": {
                "ok": False,
                "stage": "launch",
                "error": "probe detail",
                "forensics": {"available": True},
            },
            "browserFallbackEnvironmentBlocked": True,
            "browserFallbackEnvironmentBlockedSources": 3,
            "browserFallbackQueueCount": 4,
        },
        "sources": [{"name": "source_a", "status": "ok"}],
    }

    write_fetch_report_summary_artifact(report_path, terminal_report)

    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert set(snapshot) == {"runId", "finishedAt", "sourceHealth", "runtime"}
    assert snapshot["runId"] == "fetch_done"
    assert snapshot["finishedAt"] == "2026-07-02T09:30:00Z"
    assert snapshot["sourceHealth"] == {
        "totalSources": 1168,
        "failedSources": 95,
        "hardFailedSources": 93,
        "retryableHardFailedSources": 91,
        "zeroJobsKeptSources": 28,
        "skippedOrExcludedSources": 654,
        "zeroKeptNeedsReviewSources": 330,
        "zeroKeptNeedsReviewNonFailedSources": 330,
        "browserFallbackRecommendedSources": 5,
        "browserFallbackAttemptedSources": 64,
        "browserFallbackFailedSources": 0,
        "browserFallbackEnvironmentBlockedSources": 3,
    }
    assert snapshot["runtime"] == {
        "browserFallbackDemand": terminal_report["runtime"]["browserFallbackDemand"]
    }
    assert "sources" not in snapshot

    active_task = {
        "taskType": "fetch",
        "runId": "fetch_active",
        "startedAt": "2026-07-02T10:00:00Z",
        "status": "running",
        "active": True,
        "taskProgress": {"active": True, "phaseKey": "executing_sources", "counts": {}},
    }
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_TASKS_PATH, active_task)
    write_fetch_report_summary_artifact(
        report_path,
        {
            **active_task,
            "taskProgress": {
                "active": True,
                "phaseKey": "executing_sources",
                "counts": {"sourceCount": 1168, "failedSources": 0, "excludedSources": 0},
            },
            "summary": {"failedSources": 0, "successfulSources": 0, "excludedSources": 0},
            "sources": [{"name": "source_a", "status": "running", "keptCount": 0}],
        },
        include_sources=False,
    )

    assert snapshot_path.exists()
    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()
    kpis = payload["kpis"]
    assert kpis["sourceOutcomeSummary"]["hardFailedSources"] == 93
    assert kpis["sourceOutcomeSummary"]["zeroKeptNeedsReviewNonFailedSources"] == 330
    assert kpis["browserFallbackDemand"]["attempts"] == 64
    assert "browserFallbackHealth" not in kpis
    assert "browserFallbackEnvironmentBlocked" not in kpis
    assert "browserFallbackEnvironmentBlockedSources" not in kpis
    assert "browserFallbackQueuePages" not in kpis

    write_fetch_report_summary_artifact(
        report_path,
        {
            "runId": "fetch_done_2",
            "status": "ok",
            "startedAt": "2026-07-02T11:00:00Z",
            "finishedAt": "2026-07-02T11:20:00Z",
            "sourceHealth": {"totalSources": 1000, "hardFailedSources": 30},
        },
    )
    replaced = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert replaced["runId"] == "fetch_done_2"
    assert replaced["finishedAt"] == "2026-07-02T11:20:00Z"
    assert replaced["sourceHealth"] == {"totalSources": 1000, "hardFailedSources": 30}
    assert "runtime" not in replaced

    write_fetch_report_summary_artifact(
        report_path,
        {
            "runId": "fetch_failed",
            "status": "error",
            "startedAt": "2026-07-02T12:00:00Z",
            "finishedAt": "2026-07-02T12:01:00Z",
            "summary": {"errorCode": "setup_crashed"},
            "runtime": {"browserFallbackDemand": {"attempts": 5, "refused": 0}},
        },
    )
    after_failure = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert after_failure["runId"] == "fetch_done_2"
    assert after_failure["sourceHealth"] == {"totalSources": 1000, "hardFailedSources": 30}


def test_active_summary_write_backfills_last_completed_snapshot_from_terminal_sidecar(
    admin_bridge_entrypoint_root,
):
    report_path = admin_bridge.JOBS_FETCH_REPORT_PATH
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    snapshot_path = fetch_report_last_completed_summary_path(report_path)
    terminal_sidecar = {
        "runId": "fetch_previous",
        "status": "ok",
        "finishedAt": "2026-07-02T08:00:00Z",
        "sourceHealth": {"totalSources": 1180, "hardFailedSources": 35},
        "runtime": {
            "browserFallbackDemand": {"attempts": 7, "refused": 1, "pages": 6},
            "browserFallbackHealth": {"ok": False},
        },
    }
    admin_bridge.save_json_atomic(summary_path, terminal_sidecar)
    assert not snapshot_path.exists()

    write_fetch_report_summary_artifact(
        report_path,
        {
            "runId": "fetch_active",
            "status": "running",
            "taskProgress": {"active": True, "phaseKey": "executing_sources", "counts": {}},
        },
        include_sources=False,
    )

    assert json.loads(summary_path.read_text(encoding="utf-8"))["runId"] == "fetch_active"
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    assert snapshot["runId"] == "fetch_previous"
    assert snapshot["sourceHealth"] == {"totalSources": 1180, "hardFailedSources": 35}
    assert snapshot["runtime"]["browserFallbackDemand"]["attempts"] == 7


def test_active_fetch_without_a_prior_completed_summary_omits_outcome_fields(
    admin_bridge_entrypoint_root,
):
    report_path = admin_bridge.JOBS_FETCH_REPORT_PATH
    active_task = {
        "taskType": "fetch",
        "runId": "fetch_first",
        "startedAt": "2026-07-02T10:10:00Z",
        "status": "running",
        "active": True,
        "taskProgress": {"active": True, "phaseKey": "executing_sources", "counts": {}},
    }
    admin_bridge.save_json_atomic(admin_bridge.JOBS_FETCH_TASKS_PATH, active_task)
    write_fetch_report_summary_artifact(report_path, active_task, include_sources=False)

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert "sourceOutcomeSummary" not in payload["kpis"]
    assert "browserFallbackDemand" not in payload["kpis"]
    assert not fetch_report_last_completed_summary_path(report_path).exists()


def test_active_fetch_uses_last_good_snapshot_over_a_failed_terminal_sidecar(
    admin_bridge_entrypoint_root,
):
    report_path = admin_bridge.JOBS_FETCH_REPORT_PATH
    write_fetch_report_summary_artifact(
        report_path,
        {
            "runId": "fetch_good",
            "status": "ok",
            "finishedAt": "2026-07-02T08:00:00Z",
            "sourceHealth": {"totalSources": 1168, "hardFailedSources": 93},
            "runtime": {"browserFallbackDemand": {"attempts": 64, "refused": 0}},
        },
    )
    write_fetch_report_summary_artifact(
        report_path,
        {
            "runId": "fetch_failed",
            "status": "error",
            "finishedAt": "2026-07-02T09:00:00Z",
            "sourceHealth": {"totalSources": 1000, "hardFailedSources": 400},
        },
    )
    admin_bridge.save_json_atomic(
        admin_bridge.JOBS_FETCH_TASKS_PATH,
        {
            "taskType": "fetch",
            "runId": "fetch_active",
            "startedAt": "2026-07-02T10:00:00Z",
            "status": "running",
            "active": True,
            "taskProgress": {"active": True, "phaseKey": "executing_sources", "counts": {}},
        },
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert payload["kpis"]["sourceOutcomeSummary"] == {
        "totalSources": 1168,
        "hardFailedSources": 93,
    }
    assert payload["kpis"]["browserFallbackDemand"]["attempts"] == 64


def test_fetch_kpis_summary_exposes_browser_fallback_health(admin_bridge_entrypoint_root):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {
            "runId": "fetch_browser_health_1",
            "runtime": {
                "browserFallbackHealth": {
                    "ok": False,
                    "stage": "launch",
                    "errorType": "executable_does_not_exist",
                    "error": "Executable doesn't exist at /snap/chromium",
                    "durationMs": 120,
                    "lastFailureAt": "2026-11-06T10:53:32+00:00",
                }
            },
        },
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert payload["kpis"]["browserFallbackHealth"] == {
        "ok": False,
        "durationMs": 120,
        "stage": "launch",
        "errorType": "executable_does_not_exist",
        "error": "Executable doesn't exist at /snap/chromium",
        "lastFailureAt": "2026-11-06T10:53:32+00:00",
    }
    assert payload["status"] == "warning"
    alert = next(row for row in payload["alerts"] if row.get("id") == "browser_fallback_health")
    assert alert["severity"] == "warning"
    assert "Browser fallback probe failed at launch" in alert["message"]


def test_fetch_kpis_summary_exposes_browser_fallback_demand_split(
    admin_bridge_entrypoint_root,
):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {
            "runId": "fetch_browser_demand_1",
            "runtime": {
                "browserFallbackDemand": {
                    "attempts": 264,
                    "refused": 250,
                    "pages": 14,
                    "servedWithHtml": 0,
                    "servedEmpty": 14,
                    "servedEmptyEnvironment": 14,
                    "servedEmptyPage": 0,
                }
            },
        },
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    # Refused demand (breaker in cooldown) and a crashed browser are both attempted
    # fallbacks; only this split says which one the report's 264/264 means.
    assert payload["kpis"]["browserFallbackDemand"] == {
        "attempts": 264,
        "refused": 250,
        "pages": 14,
        "servedWithHtml": 0,
        "servedEmpty": 14,
        "servedEmptyEnvironment": 14,
        "servedEmptyPage": 0,
    }


def test_fetch_kpis_summary_treats_boolean_false_browser_health_as_failed(
    admin_bridge_entrypoint_root,
):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {"runId": "fetch_browser_health_false_1", "runtime": {"browserFallbackHealth": False}},
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert payload["kpis"]["browserFallbackHealth"] == {"ok": False}
    assert payload["status"] == "warning"
    assert any(row.get("id") == "browser_fallback_health" for row in payload["alerts"])


def test_fetch_kpis_summary_exposes_browser_environment_blocked(admin_bridge_entrypoint_root):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    admin_bridge.save_json_atomic(
        summary_path,
        {
            "runId": "fetch_browser_blocked_1",
            "sourceHealth": {
                "browserFallbackAttemptedSources": 35,
                "browserFallbackEnvironmentBlockedSources": 12,
            },
            "runtime": {
                "browserFallbackEnvironmentBlocked": True,
                "browserFallbackEnvironmentBlockedSources": 12,
                "browserFallbackQueueCount": 16,
                "browserFallbackHealth": {
                    "ok": False,
                    "stage": "launch",
                    "errorType": "RuntimeError",
                    "error": "Executable doesn't exist at /snap/chromium",
                },
            },
        },
    )

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert payload["kpis"]["browserFallbackEnvironmentBlocked"] is True
    assert payload["kpis"]["browserFallbackEnvironmentBlockedSources"] == 12
    assert payload["kpis"]["browserFallbackQueuePages"] == 16
    assert payload["status"] == "warning"
    alert = next(row for row in payload["alerts"] if row.get("id") == "browser_fallback_health")
    assert "Browser fallback environment blocked at launch" in alert["message"]
    assert "for 12 sources" in alert["message"]


def test_fetch_kpis_summary_omits_source_outcome_without_sidecar(admin_bridge_entrypoint_root):
    summary_path = admin_bridge.JOBS_FETCH_REPORT_PATH.with_name("jobs-fetch-report-summary.json")
    summary_path.unlink(missing_ok=True)

    payload = admin_bridge._get_ops_api().compute_ops_fetch_kpis_summary()

    assert "sourceOutcomeSummary" not in payload["kpis"]
    assert "browserFallbackHealth" not in payload["kpis"]
    assert "browserFallbackDemand" not in payload["kpis"]
