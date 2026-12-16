from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.jobs import pipeline_run_setup
from src.jobs.common.contracts_dedup_review_state import read_dedup_review_state_artifact
from src.jobs.common.contracts_source_policy_review_state import (
    read_source_policy_review_state_artifact,
)
from src.jobs.pipeline_run_setup import prepare_pipeline_run
from src.pipeline_io import write_pipeline_rows_sidecar


class _NoopRedirectResolver:
    def seed_cache(self, _cache: dict[str, str]) -> None:
        return None


def _prepare_pipeline_run(tmp_path: Path, **kwargs):
    return prepare_pipeline_run(
        output_dir=tmp_path,
        run_id="fetch_prep_1",
        started_at_override="2026-07-02T10:00:00+00:00",
        source_loaders=[],
        default_source_loaders=lambda **_kwargs: [],
        build_redirect_resolver_fn=lambda **_kwargs: _NoopRedirectResolver(),
        **kwargs,
    )


def _write_damaged_sidecar(json_path: Path) -> None:
    # Valid gzip header, corrupt deflate body -> zlib.error, not BadGzipFile.
    json_path.with_name(json_path.name + ".rows.jsonl.gz").write_bytes(
        b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03garbage"
    )


def test_prepare_pipeline_run_writes_prep_progress_before_source_execution(
    tmp_path: Path,
) -> None:
    setup = _prepare_pipeline_run(tmp_path)
    try:
        task_state = json.loads(setup.paths.task_state_path.read_text(encoding="utf-8"))
        progress = task_state["taskProgress"]
        assert progress["phaseKey"] == "initializing_runtime"
        assert progress["phaseLabel"] == "Initializing fetch runtime"
        assert task_state["workItems"] == []

        report = json.loads(setup.paths.report_path.read_text(encoding="utf-8"))
        setup_timing = (report.get("runtime") or {}).get("setupTiming") or {}
        # ponytail: phaseOrder is append-only and may include interleaved
        # sub-stage keys like "loading_state/read_source_state" that the bench
        # uses to attribute inside-loading-state cost. Assert the anchor
        # sequence is preserved as a subsequence rather than pinning an exact
        # list, so new observability emits don't churn this test.
        expected_anchors = [
            "loading_state",
            "seeding_existing_output",
            "selecting_sources",
            "applying_exclusions",
            "initializing_runtime",
        ]
        phase_order = setup_timing["phaseOrder"]
        cursor = 0
        for anchor in expected_anchors:
            while cursor < len(phase_order) and phase_order[cursor] != anchor:
                cursor += 1
            assert cursor < len(phase_order), f"missing anchor phase: {anchor}"
            cursor += 1
        assert "totalSetupMs" in setup_timing
        assert setup_timing["counts"]["selectedSourceCount"] == 0
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_seeds_review_state_without_overwriting(tmp_path: Path) -> None:
    dedup_path = tmp_path / "dedup-review-state.json"
    existing = {
        "schemaVersion": "1.0",
        "updatedAt": "2026-04-01T00:00:00+00:00",
        "summary": {"totalPairs": 0, "reviewedSafeCount": 0, "confirmedBlockingCount": 0},
        "pairs": {},
    }
    dedup_path.write_text(json.dumps(existing), encoding="utf-8")

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert json.loads(dedup_path.read_text(encoding="utf-8")) == existing
        dedup_state, dedup_warning = read_dedup_review_state_artifact(dedup_path)
        assert dedup_warning == ""
        assert dedup_state["summary"]["totalPairs"] == 0
        policy_state, policy_warning = read_source_policy_review_state_artifact(
            tmp_path / "source-policy-review-state.json"
        )
        assert policy_warning == ""
        assert policy_state["summary"]["totalPairs"] == 0
    finally:
        setup.stop_progress_reporter()


def test_existing_output_has_rows_prefers_sidecar_without_parsing_blob(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text("not valid json", encoding="utf-8")
    write_pipeline_rows_sidecar(json_path, [{"source": "source_1"}])
    monkeypatch.setattr(
        pipeline_run_setup,
        "read_json",
        lambda *_args, **_kwargs: pytest.fail("parsed the unified JSON blob"),
    )

    assert pipeline_run_setup._existing_output_has_rows(json_path) is True


def test_existing_output_has_rows_empty_sidecar_is_authoritative(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text(json.dumps({"jobs": [{"source": "source_1"}]}), encoding="utf-8")
    write_pipeline_rows_sidecar(json_path, [])
    monkeypatch.setattr(
        pipeline_run_setup,
        "read_json",
        lambda *_args, **_kwargs: pytest.fail("parsed the unified JSON blob"),
    )

    assert pipeline_run_setup._existing_output_has_rows(json_path) is False


def test_existing_output_has_rows_falls_back_to_blob_without_sidecar(tmp_path: Path) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text(json.dumps({"jobs": [{"source": "source_1"}]}), encoding="utf-8")
    assert pipeline_run_setup._existing_output_has_rows(json_path) is True

    json_path.write_text(json.dumps({"jobs": []}), encoding="utf-8")
    assert pipeline_run_setup._existing_output_has_rows(json_path) is False


def test_existing_output_has_rows_rejects_damaged_sidecar(tmp_path: Path) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text(json.dumps({"jobs": [{"source": "source_1"}]}), encoding="utf-8")
    _write_damaged_sidecar(json_path)

    assert pipeline_run_setup._existing_output_has_rows(json_path) is False


def test_prepare_pipeline_run_survives_damaged_rows_sidecar(tmp_path: Path) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text(json.dumps({"jobs": [{"source": "source_1"}]}), encoding="utf-8")
    _write_damaged_sidecar(json_path)

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert setup.effective_seed_from_existing_output is False
        assert setup.runtime_payload["setupTiming"]["counts"]["incrementalCacheEnabled"] is False
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_cold_seeds_when_explicit_seed_sidecar_is_damaged(
    tmp_path: Path,
) -> None:
    json_path = tmp_path / "jobs-unified.json"
    json_path.write_text(json.dumps({"jobs": [{"source": "source_1"}]}), encoding="utf-8")
    _write_damaged_sidecar(json_path)

    setup = _prepare_pipeline_run(tmp_path, seed_from_existing_output=True)
    try:
        assert setup.effective_seed_from_existing_output is False
        assert setup.seeded_row_count == 0
        assert setup.runtime_payload["setupTiming"]["counts"]["incrementalCacheEnabled"] is False
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_cold_seeds_when_sidecar_is_partly_corrupt(tmp_path: Path) -> None:
    json_path = tmp_path / "jobs-unified.json"
    write_pipeline_rows_sidecar(json_path, [{"source": "source_1"}])
    sidecar = json_path.with_name(json_path.name + ".rows.jsonl.gz")
    sidecar.write_bytes(sidecar.read_bytes() + b"garbage")

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert setup.effective_seed_from_existing_output is False
        assert setup.seeded_row_count == 0
        assert setup.runtime_payload["setupTiming"]["counts"]["incrementalCacheEnabled"] is False
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_captures_preserved_identity_before_overwriting_report(
    tmp_path: Path,
) -> None:
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {
                "runId": "original_run",
                "startedAt": "2026-07-01T09:00:00+00:00",
                "finishedAt": "2026-07-01T09:05:00+00:00",
            }
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps({"runId": "original_run", "summary": {"preservedPreviousOutput": False}}),
        encoding="utf-8",
    )

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert setup.previous_run_identity == {
            "runId": "original_run",
            "startedAt": "2026-07-01T09:00:00+00:00",
            "finishedAt": "2026-07-01T09:05:00+00:00",
        }
        # Setup's progress write replaced that terminal report afterwards.
        active_report = json.loads(setup.paths.report_path.read_text(encoding="utf-8"))
        assert active_report["runId"] == "fetch_prep_1"
        assert active_report["finishedAt"] == ""
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_uses_the_success_sidecar_behind_a_bridge_shell(
    tmp_path: Path,
) -> None:
    # A bridge launch claims the report slot with a new-run shell before the
    # child starts; the previous terminal success sidecar still names the feed.
    (tmp_path / "jobs-fetch-report.json").write_text(
        json.dumps(
            {"runId": "fetch_new", "startedAt": "s2", "finishedAt": "", "status": "running"}
        ),
        encoding="utf-8",
    )
    (tmp_path / "jobs-fetch-report-summary.json").write_text(
        json.dumps(
            {
                "runId": "fetch_prev",
                "status": "ok",
                "startedAt": "s1",
                "finishedAt": "f1",
                "summary": {"preservedPreviousOutput": False},
            }
        ),
        encoding="utf-8",
    )

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert setup.previous_run_identity == {
            "runId": "fetch_prev",
            "startedAt": "s1",
            "finishedAt": "f1",
        }
    finally:
        setup.stop_progress_reporter()


def test_prepare_pipeline_run_does_not_parse_lifecycle_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lifecycle_path = tmp_path / "jobs-lifecycle-state.json"
    lifecycle_path.write_text(json.dumps({"schemaVersion": "1", "jobs": {}}), encoding="utf-8")
    from src.jobs import state_lifecycle_normalization

    monkeypatch.setattr(
        state_lifecycle_normalization,
        "read_json_object",
        lambda *_args, **_kwargs: pytest.fail("setup parsed the lifecycle state"),
    )

    setup = _prepare_pipeline_run(tmp_path)
    try:
        assert setup.lifecycle_rows is None
        assert setup.lifecycle_state_fingerprint is not None
        assert "lifecycleRows" not in setup.runtime_payload["setupTiming"]["counts"]
        task_state = json.loads(setup.paths.task_state_path.read_text(encoding="utf-8"))
        assert "lifecycleRows" not in task_state["taskProgress"]["counts"]
    finally:
        setup.stop_progress_reporter()
