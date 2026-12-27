"""Tests for the measured pattern-probe threshold, time slice, and backlog."""

from __future__ import annotations

import json
from typing import Any

from src.source_discovery import config as discovery_config_module
from src.source_discovery import orchestrator_probe, pattern_probe_budget
from src.source_discovery.scoring import resolve_discovery_thresholds

from ._helpers import (
    _directory_audit_result,
    discovery_config_without_generator_stages,
    discovery_orchestrator,
    mock,
    override_discovery_runtime,
    sd,
    workspace_tmpdir,
)


def _pattern_row(slug: str, *, score: int = 14) -> dict[str, Any]:
    return {
        "name": f"{slug.title()} Studio (Greenhouse)",
        "studio": f"{slug.title()} Studio",
        "adapter": "greenhouse",
        "slug": slug,
        "api_url": f"https://boards-api.greenhouse.io/v1/boards/{slug}/jobs?content=true",
        "discoveryMethod": "pattern",
        "discoveryStage": "provider_pattern",
        "evidenceScore": score,
        "evidenceTypes": ["seed_provider_hint", "seed_catalog"],
    }


def _ids(rows: list[dict[str, Any]]) -> set[str]:
    return {str(row.get("slug") or "") for row in rows}


def _run_config(
    *, budget: int = 0, threshold: int = 14, time_budget: int | None = None
) -> dict[str, Any]:
    config = discovery_config_without_generator_stages()
    config["stageToggles"] = {
        "curatedSeed": False,
        "sheetDirectory": False,
        "providerPatterns": True,
        "seedCareersScan": False,
        "gamesmap": False,
        "gameprog": False,
        "gamedevmap": False,
        "webSearch": False,
    }
    thresholds: dict[str, Any] = {
        "patternProviderProbeThreshold": threshold,
        "patternProbeBudgetPerRun": budget,
    }
    if time_budget is not None:
        thresholds["patternProbeTimeBudgetSeconds"] = time_budget
    config["thresholds"] = thresholds
    return config


def _run_with_rows(
    root,
    rows: list[dict[str, Any]],
    *,
    budget: int = 0,
    threshold: int = 14,
    time_budget: int | None = None,
    jobs_found: int = 0,
    calls: list[str] | None = None,
) -> dict[str, Any]:
    seen = calls if calls is not None else []

    def fake_probe(candidate, *args: Any, **kwargs: Any) -> tuple[bool, int, str]:
        seen.append(str(candidate.get("studio") or candidate.get("name") or ""))
        return True, jobs_found, ""

    with (
        mock.patch.object(
            discovery_orchestrator,
            "build_pattern_candidates",
            side_effect=lambda *args, **kwargs: [dict(row) for row in rows],
        ),
        mock.patch.object(discovery_orchestrator, "async_probe_candidate", side_effect=fake_probe),
        mock.patch.object(
            discovery_orchestrator,
            "run_sheet_directory_audit",
            return_value=_directory_audit_result(),
        ),
        mock.patch.object(
            discovery_orchestrator,
            "run_web_search_directory_audit",
            return_value=_directory_audit_result(),
        ),
        mock.patch.object(
            discovery_orchestrator, "discover_gamesmap_candidates", return_value=([], [], [])
        ),
        mock.patch.object(
            discovery_orchestrator, "discover_gameprog_candidates", return_value=([], [], [])
        ),
        mock.patch.object(discovery_orchestrator, "load_url_patches", return_value={}),
        mock.patch.object(discovery_orchestrator, "save_url_patch_manifest", return_value=None),
        mock.patch.object(discovery_orchestrator, "read_source_state", return_value={}),
    ):
        return sd.run_discovery(
            timeout_s=1,
            top_n=0,
            mode="dynamic",
            include_web_search=False,
            discovery_config=_run_config(
                budget=budget, threshold=threshold, time_budget=time_budget
            ),
        )


def test_pattern_probe_defaults_measure_threshold_and_time_slices() -> None:
    assert discovery_config_module.PATTERN_PROVIDER_PROBE_THRESHOLD == 14
    assert discovery_config_module.PATTERN_PROBE_BUDGET_PER_RUN == 0
    assert discovery_config_module.PATTERN_PROBE_TIME_SLICE_S == 60
    assert discovery_config_module.PENDING_REPROBE_PER_RUN == 0
    assert discovery_config_module.PENDING_REPROBE_TIME_SLICE_S == 30
    defaults = resolve_discovery_thresholds({})
    assert defaults["patternProviderProbeThreshold"] == 14
    assert defaults["patternProbeBudgetPerRun"] == 0
    assert defaults["patternProbeTimeBudgetSeconds"] == 60
    assert defaults["pendingReprobePerRun"] == 0
    assert defaults["pendingReprobeTimeBudgetSeconds"] == 30
    assert (
        int(
            resolve_discovery_thresholds({"thresholds": {"patternProbeBudgetPerRun": 7}})[
                "patternProbeBudgetPerRun"
            ]
        )
        == 7
    )
    assert (
        int(
            resolve_discovery_thresholds({"thresholds": {"patternProbeBudgetPerRun": -3}})[
                "patternProbeBudgetPerRun"
            ]
        )
        == 0
    )


def test_load_discovery_config_migrates_legacy_limits_but_keeps_overrides(tmp_path) -> None:
    legacy = tmp_path / "source-discovery-config.json"
    legacy.write_text(
        json.dumps(
            {
                "thresholds": {
                    "patternProviderProbeThreshold": 24,
                    "patternProbeBudgetPerRun": 250,
                    "pendingReprobePerRun": 40,
                }
            }
        ),
        encoding="utf-8",
    )
    loaded = discovery_config_module.load_discovery_config(legacy)
    assert loaded["thresholds"]["patternProviderProbeThreshold"] == 14
    assert loaded["thresholds"]["patternProbeBudgetPerRun"] == 0
    assert loaded["thresholds"]["pendingReprobePerRun"] == 0

    override = tmp_path / "override.json"
    override.write_text(
        json.dumps({"thresholds": {"patternProviderProbeThreshold": 32}}), encoding="utf-8"
    )
    assert (
        discovery_config_module.load_discovery_config(override)["thresholds"][
            "patternProviderProbeThreshold"
        ]
        == 32
    )


def test_selector_rotates_across_two_runs(tmp_path) -> None:
    # Input order is the candidate order, not source-identity order.
    rows = [_pattern_row(slug) for slug in ("zulu", "yankee", "alpha", "bravo")]
    path = pattern_probe_budget.state_path(tmp_path)
    first = pattern_probe_budget.select_rows(rows, limit=2, attempts={}, prior_by_id={})
    pattern_probe_budget.record_attempts(path, first, at="2026-12-12T10:00:00+00:00")
    second = pattern_probe_budget.select_rows(
        rows,
        limit=2,
        attempts=pattern_probe_budget.load_attempts(path),
        prior_by_id={},
    )
    assert _ids(first) == {"zulu", "yankee"}
    assert _ids(second) == {"alpha", "bravo"}
    assert _ids(first).isdisjoint(_ids(second))


def test_recently_probed_row_is_not_picked_while_unprobed_row_waits(tmp_path) -> None:
    rows = [_pattern_row("alpha"), _pattern_row("bravo")]
    attempts = {
        "greenhouse:slug:alpha": {
            "lastAttemptAt": "2026-12-12T09:00:00+00:00",
            "attempts": 1,
        }
    }
    picked = pattern_probe_budget.select_rows(rows, limit=1, attempts=attempts, prior_by_id={})
    assert _ids(picked) == {"bravo"}


def test_count_cap_limits_pattern_probes_and_reports_backlog() -> None:
    rows = [_pattern_row(slug) for slug in ("alpha", "bravo", "charlie", "delta")]
    with workspace_tmpdir("source-discovery-pattern-budget") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            report = _run_with_rows(root, rows, budget=2, jobs_found=0, calls=calls)
            summary = report["summary"]
            assert len(calls) == 2
            assert summary["patternProbeBudgetPerRun"] == 2
            assert summary["patternProbeBudgetEligibleCount"] == 4
            assert summary["patternProbeBudgetPickedCount"] == 2
            assert summary["patternProbeBudgetSkippedCount"] == 2
            assert summary["patternProbeDoneCount"] == 2
            assert summary["patternProbeWaitingCount"] == 2
            assert summary["patternProbeEstimatedRunsToClear"] == 1
            assert summary["patternProbeBacklog"]["waiting"] == 2
            assert summary["patternProbeBacklog"]["doneThisRun"] == 2
            assert summary["patternProbeBacklog"]["estimatedRunsToClear"] == 1
            assert "oldestWaitingAt" in summary["patternProbeBacklog"]
            assert "oldestAgeSeconds" in summary["patternProbeBacklog"]
            assert summary["leftover"]["remainingCount"] == 2
            assert summary["leftover"]["clearedThisRun"] == 2
            assert summary["leftover"]["estimatedRunsToClear"] == 1
            assert summary["leftover"]["byQueue"]["patternProbe"]["remainingCount"] == 2
            assert "oldestAgeSeconds" in summary["leftover"]
            assert summary["skippedLowEvidenceProbeCount"] == 0
            assert summary["probeRatePct"] == 100.0
            assert summary["thresholds"]["patternProbeBudgetPerRun"] == 2
            attempts = pattern_probe_budget.load_attempts(pattern_probe_budget.state_path(root))
            assert len(attempts) == 2


def test_explicit_pattern_count_cap_runs_with_zero_time_budget() -> None:
    rows = [_pattern_row(slug) for slug in ("alpha", "bravo", "charlie")]
    with workspace_tmpdir("source-discovery-pattern-count-zero-time") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            report = _run_with_rows(root, rows, budget=2, time_budget=0, calls=calls)
            summary = report["summary"]
            assert len(calls) == 2
            assert summary["patternProbeDoneCount"] == 2
            assert summary["patternProbeWaitingCount"] == 1
            assert summary["patternProbeEstimatedRunsToClear"] == 1
            assert summary["patternProbeTimeSliceExhausted"] is False


def test_pattern_probe_time_slice_defers_leftover_and_next_run_continues(
    monkeypatch,
) -> None:
    rows = [_pattern_row(f"studio-{index:03d}") for index in range(100)]
    with workspace_tmpdir("source-discovery-pattern-slice") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            first_calls: list[str] = []
            # start clock, pre-chunk check, post-chunk check, final elapsed read
            ticks = iter([0.0, 0.0, 30.0, 30.0])
            monkeypatch.setattr(orchestrator_probe, "_monotonic", lambda: next(ticks))
            report = _run_with_rows(
                root, rows, budget=0, time_budget=1, jobs_found=0, calls=first_calls
            )
            summary = report["summary"]
            assert len(first_calls) == 40
            assert summary["patternProbeTimeBudgetSeconds"] == 1.0
            assert summary["patternProbeDoneCount"] == 40
            assert summary["patternProbeWaitingCount"] == 60
            assert summary["patternProbeDeferredByTimeSliceCount"] == 60
            assert summary["patternProbeTimeSliceExhausted"] is True
            assert summary["patternProbeEstimatedRunsToClear"] == 2
            assert summary["patternProbeTimeSliceElapsedMs"] == 30000
            attempts = pattern_probe_budget.load_attempts(pattern_probe_budget.state_path(root))
            assert len(attempts) == 40

            second_calls: list[str] = []
            ticks_second = iter([0.0, 0.0, 30.0, 30.0])
            monkeypatch.setattr(orchestrator_probe, "_monotonic", lambda: next(ticks_second))
            second = _run_with_rows(
                root, rows, budget=0, time_budget=1, jobs_found=0, calls=second_calls
            )
            second_summary = second["summary"]
            # Second run probes only unattempted rows first; the first 40 are new.
            assert len(second_calls) == 40
            assert set(first_calls).isdisjoint(second_calls)
            assert second_summary["patternProbeDoneCount"] == 40
            assert second_summary["patternProbeWaitingCount"] == 20
            assert second_summary["patternProbeDeferredByTimeSliceCount"] == 60
            assert second_summary["patternProbeTimeSliceExhausted"] is True
            assert second_summary["patternProbeEstimatedRunsToClear"] == 2
            assert second_summary["patternProbeBacklog"]["estimatedRunsToClear"] == 2
            attempts_after = pattern_probe_budget.load_attempts(
                pattern_probe_budget.state_path(root)
            )
            assert len(attempts_after) == 80


def test_deferred_pattern_rows_stay_in_leftover_after_prior_attempts(monkeypatch) -> None:
    stamp = "2026-12-10T00:00:00+00:00"
    rows = [_pattern_row(f"studio-{index:03d}") for index in range(100)]
    with workspace_tmpdir("source-discovery-pattern-deferred-leftover") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            pattern_probe_budget.record_attempts(
                pattern_probe_budget.state_path(root), rows, at=stamp
            )
            ticks = iter([0.0, 0.0, 30.0, 30.0])
            monkeypatch.setattr(orchestrator_probe, "_monotonic", lambda: next(ticks))
            report = _run_with_rows(root, rows, budget=0, time_budget=1, jobs_found=0, calls=[])
            summary = report["summary"]
            leftover = summary["leftover"]["byQueue"]["patternProbe"]
            assert summary["patternProbeWaitingCount"] == 0
            assert summary["patternProbeDoneCount"] == 40
            assert summary["patternProbeDeferredByTimeSliceCount"] == 60
            assert leftover["remainingCount"] == 60
            assert leftover["clearedThisRun"] == 40
            assert leftover["estimatedRunsToClear"] == 2
            assert summary["patternProbeEstimatedRunsToClear"] == 2
            assert summary["patternProbeBacklog"]["estimatedRunsToClear"] == 2
            assert leftover["oldestWaitingAt"] == stamp
            assert leftover["oldestAgeSeconds"] is not None
            assert summary["leftover"]["remainingCount"] == 60


def test_pattern_rows_pass_at_measured_score_threshold() -> None:
    rows = [_pattern_row("alpha", score=30), _pattern_row("bravo", score=14)]
    with workspace_tmpdir("source-discovery-pattern-threshold") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            report = _run_with_rows(root, rows, time_budget=60, jobs_found=1, calls=calls)
            summary = report["summary"]
            assert set(calls) == {"Alpha Studio", "Bravo Studio"}
            assert summary["patternProbeBudgetPickedCount"] == 2
            assert summary["patternProbeDoneCount"] == 2
            assert summary["patternProbeWaitingCount"] == 0
            assert summary["skippedLowEvidenceProbeCount"] == 0
            assert summary["probedCount"] == 2


def test_pattern_backlog_reports_oldest_waiting_age() -> None:
    stamp = "2026-12-10T00:00:00+00:00"
    rows = [{**_pattern_row(f"studio-{index:02d}"), "discoveredAt": stamp} for index in range(4)]
    with workspace_tmpdir("source-discovery-pattern-oldest") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            report = _run_with_rows(root, rows, budget=1, jobs_found=0)
            backlog = report["summary"]["patternProbeBacklog"]
            assert backlog["waiting"] == 3
            assert backlog["oldestWaitingAt"] == stamp
            assert backlog["oldestAgeSeconds"] is not None
            assert backlog["oldestAgeSeconds"] > 0
            assert report["summary"]["leftover"]["oldestAgeSeconds"] == backlog["oldestAgeSeconds"]


def test_queue_caps_still_win_after_the_budget_picks_rows() -> None:
    rows = [_pattern_row("alpha"), _pattern_row("bravo")]
    with workspace_tmpdir("source-discovery-pattern-caps") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            with mock.patch.object(
                discovery_orchestrator,
                "ADAPTER_QUEUE_CAPS",
                {**discovery_orchestrator.ADAPTER_QUEUE_CAPS, "greenhouse": 1},
            ):
                report = _run_with_rows(root, rows, budget=2, jobs_found=1, calls=calls)
            summary = report["summary"]
            assert len(calls) == 2
            assert summary["patternProbeBudgetPickedCount"] == 2
            assert summary["queuedCandidateCount"] == 1
            assert summary["discoverableButDeferredCount"] == 1
            assert summary["deferredReasons"] == {"adapter_cap": 1}
