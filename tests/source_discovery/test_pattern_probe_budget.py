"""Tests for the rotating speculative pattern-probe budget."""

from __future__ import annotations

from typing import Any

from src.source_discovery import config as discovery_config_module
from src.source_discovery import pattern_probe_budget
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


def _run_config(*, budget: int, threshold: int = 24) -> dict[str, Any]:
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
    config["thresholds"] = {
        "patternProviderProbeThreshold": threshold,
        "patternProbeBudgetPerRun": budget,
    }
    return config


def _run_with_rows(
    root,
    rows: list[dict[str, Any]],
    *,
    budget: int,
    threshold: int = 24,
    jobs_found: int = 0,
    calls: list[str] | None = None,
) -> dict[str, Any]:
    seen = calls if calls is not None else []

    def fake_probe(candidate, *args: Any, **kwargs: Any) -> tuple[bool, int, str]:
        seen.append(str(candidate.get("name") or ""))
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
            discovery_config=_run_config(budget=budget, threshold=threshold),
        )


def test_pattern_probe_budget_default_and_config_override() -> None:
    assert discovery_config_module.PATTERN_PROBE_BUDGET_PER_RUN == 250
    assert discovery_config_module.DEFAULT_DISCOVERY_THRESHOLDS["patternProbeBudgetPerRun"] == 250
    assert int(resolve_discovery_thresholds({})["patternProbeBudgetPerRun"]) == 250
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


def test_budget_picks_below_threshold_rows_and_reports_them() -> None:
    rows = [_pattern_row(slug) for slug in ("alpha", "bravo", "charlie", "delta")]
    with workspace_tmpdir("source-discovery-pattern-budget") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            report = _run_with_rows(root, rows, budget=2, jobs_found=0, calls=calls)
            summary = report["summary"]
            assert summary["patternProbeBudgetPerRun"] == 2
            assert summary["patternProbeBudgetEligibleCount"] == 4
            assert summary["patternProbeBudgetPickedCount"] == 2
            assert summary["patternProbeBudgetSkippedCount"] == 2
            assert summary["skippedLowEvidenceProbeCount"] == 2
            assert summary["probedCount"] == 2
            assert summary["probeRatePct"] == 50.0
            assert summary["thresholds"]["patternProbeBudgetPerRun"] == 2
            assert len(calls) == 2
            attempts = pattern_probe_budget.load_attempts(pattern_probe_budget.state_path(root))
            assert len(attempts) == 2


def test_two_runs_pick_different_pattern_rows() -> None:
    rows = [_pattern_row(slug) for slug in ("alpha", "bravo", "charlie", "delta")]
    with workspace_tmpdir("source-discovery-pattern-rotation") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            first_calls: list[str] = []
            second_calls: list[str] = []
            _run_with_rows(root, rows, budget=2, jobs_found=0, calls=first_calls)
            _run_with_rows(root, rows, budget=2, jobs_found=0, calls=second_calls)
            assert len(first_calls) == 2
            assert len(second_calls) == 2
            assert set(first_calls).isdisjoint(set(second_calls))


def test_budget_row_passing_threshold_is_probed_as_before() -> None:
    rows = [_pattern_row("alpha", score=30), _pattern_row("bravo", score=14)]
    with workspace_tmpdir("source-discovery-pattern-threshold") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            calls: list[str] = []
            report = _run_with_rows(root, rows, budget=1, jobs_found=1, calls=calls)
            summary = report["summary"]
            assert set(calls) == {
                "Alpha Studio (Greenhouse)",
                "Bravo Studio (Greenhouse)",
            }
            assert summary["patternProbeBudgetPickedCount"] == 1
            assert summary["skippedLowEvidenceProbeCount"] == 0
            assert summary["probedCount"] == 2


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
