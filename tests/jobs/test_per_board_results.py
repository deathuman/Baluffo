"""Per-board fetch results, state, health, and breaker decisions."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

from src.jobs.adapters.plugins.provider_api.lifecycle import (
    apply_provider_cache_decision,
    skip_provider_for_cache,
)
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload
from src.jobs.common.contracts_source_health import derive_source_health
from src.jobs.interfaces import SourceLoader
from src.jobs.pipeline_loader_selection import apply_incremental_cache_exclusions
from src.jobs.reporting_board_results import (
    build_board_outcome_counts,
    build_board_result_rows,
    merge_board_state_health,
)
from src.jobs.state_incremental import get_incremental_cache_decision
from src.jobs.state_source_records import apply_circuit_breaker_exclusions
from src.jobs.state_source_state import update_source_state_rows

FAMILY = "greenhouse_boards"
GOOD = "2K (greenhouse)"
BAD = "Broken Studio (greenhouse)"
STATIC = "static_source::static:listing_url:https://static.example/careers"
FINISHED_AT = "2026-12-12T10:00:00+00:00"


def _detail(
    name: str,
    *,
    status: str = "ok",
    kept: int = 1,
    error: str = "",
    bucket: str = "",
    http_status: int = 200,
) -> dict[str, Any]:
    return {
        "name": name,
        "adapter": "greenhouse",
        "status": status,
        "fetchedCount": kept if status == "ok" else 0,
        "keptCount": kept,
        "error": error,
        "durationMs": 12,
        "httpStatus": http_status,
        "slug": name.split(" ")[0].lower(),
        "providerUrl": f"https://boards-api.greenhouse.io/v1/boards/{name.split(' ')[0].lower()}/jobs",
        "failureBucket": bucket,
    }


def _family(
    details: list[dict[str, Any]],
    *,
    status: str = "ok",
    kept: int = 1,
    error: str = "",
) -> dict[str, Any]:
    return {
        "name": FAMILY,
        "adapter": "greenhouse",
        "status": status,
        "keptCount": kept,
        "fetchedCount": kept,
        "error": error,
        "durationMs": 25,
        "details": details,
    }


def _quarantined(failures: int = 6) -> dict[str, Any]:
    return {
        "lastStatus": "error",
        "lastError": "HTTP 404 for board",
        "consecutiveFailures": failures,
        "quarantinedUntilAt": (datetime.now(UTC) + timedelta(days=7)).isoformat(),
    }


def _update(
    prior: dict[str, Any],
    report: dict[str, Any],
) -> dict[str, Any]:
    return update_source_state_rows(
        source_state_rows=prior,
        source_reports=[report],
        canonical_rows=[],
        finished_at=FINISHED_AT,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        circuit_breaker_zero_kept=3,
    )


def test_multi_board_family_writes_one_state_per_board() -> None:
    report = _family(
        [
            _detail(GOOD, kept=3),
            _detail(
                BAD,
                status="error",
                kept=0,
                error="HTTP 404 for https://boards-api.greenhouse.io/v1/boards/broken/jobs",
                bucket="site_changed",
                http_status=404,
            ),
        ],
        kept=3,
    )

    rows = _update({}, report)

    assert rows[GOOD]["lastStatus"] == "ok"
    assert rows[GOOD]["lastKeptCount"] == 3
    assert rows[GOOD]["consecutiveFailures"] == 0
    assert rows[BAD]["lastStatus"] == "error"
    assert rows[BAD]["lastError"].startswith("HTTP 404")
    assert rows[BAD]["consecutiveFailures"] == 1
    assert rows[FAMILY]["lastStatus"] == "ok"
    assert rows[FAMILY]["lastKeptCount"] == 3


def test_mixed_batch_keeps_the_good_board_healthy() -> None:
    report = _family(
        [
            _detail(GOOD, kept=5),
            _detail(BAD, status="error", kept=0, error="HTTP 503 for board", http_status=503),
        ],
        kept=5,
    )

    rows = _update({}, report)
    board_rows = merge_board_state_health(build_board_result_rows([report]), rows)
    counts = build_board_outcome_counts(board_rows)

    assert rows[GOOD]["lastStatus"] == "ok"
    assert rows[GOOD]["consecutiveFailures"] == 0
    assert rows[BAD]["lastStatus"] == "error"
    assert rows[BAD]["consecutiveFailures"] == 1
    assert len(board_rows) == 2
    assert counts["boardsTotal"] == 2
    assert counts["boardsFetched"] == 2
    assert counts["boardsWithPostings"] == 1
    assert counts["boardsFailed"] == 1
    assert sum(counts["boardsFailedByReason"].values()) == 1
    assert board_rows[0]["name"] == GOOD
    assert board_rows[1]["parentSource"] == FAMILY
    assert board_rows[0]["health"] == "healthy"
    assert board_rows[1]["health"] in {"warning", "broken"}


def test_single_board_family_gets_its_own_row_and_state() -> None:
    report: dict[str, Any] = {
        "name": "lever_sources",
        "adapter": "lever",
        "status": "ok",
        "keptCount": 2,
        "fetchedCount": 2,
        "error": "",
        "details": [
            _detail("Amanotes (lever)", kept=2),
        ],
    }
    report["details"][0]["adapter"] = "lever"

    rows = _update({}, report)
    board_rows = build_board_result_rows([report])

    assert len(board_rows) == 1
    assert board_rows[0]["name"] == "Amanotes (lever)"
    assert board_rows[0]["parentSource"] == "lever_sources"
    assert board_rows[0]["resultScope"] == "board"
    assert rows["Amanotes (lever)"]["lastStatus"] == "ok"
    assert rows["Amanotes (lever)"]["lastKeptCount"] == 2


def test_family_loader_is_not_excluded_but_a_board_quarantine_is() -> None:
    state = {
        FAMILY: _quarantined(),
        BAD: _quarantined(),
        STATIC: _quarantined(),
    }

    filtered, excluded = apply_circuit_breaker_exclusions(
        [(FAMILY, lambda **_: []), (STATIC, lambda **_: [])],
        source_state_rows=state,
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=180,
        ignore_circuit_breaker=False,
        source_report_meta={FAMILY: {"adapter": "greenhouse"}, STATIC: {"adapter": "static"}},
    )

    assert [name for name, _ in filtered] == [FAMILY]
    assert [row["name"] for row in excluded] == [STATIC]

    decision = get_incremental_cache_decision(
        BAD,
        state,
        adapter="greenhouse",
        respect_quarantine=True,
    )
    assert decision == {
        "cacheDecision": "cooldown_skip",
        "cacheDecisionReason": "circuit_breaker_active",
    }

    entry: dict[str, Any] = {
        "cacheDecision": "run_now",
        "cacheDecisionReason": "run_now",
        "status": "ok",
        "error": "",
    }
    apply_provider_cache_decision(
        entry_report=entry,
        source_name=BAD,
        adapter_name="greenhouse",
        source_state_rows=state,
        force_refresh_all=False,
    )
    assert entry["cacheDecision"] == "cooldown_skip"
    assert skip_provider_for_cache(entry) is True
    assert entry["exclusionReason"] == "cache_circuit_breaker_active"


def test_breaker_skipped_board_is_counted_separately() -> None:
    report = _family(
        [
            _detail(GOOD, kept=2),
            {
                **_detail(BAD, status="excluded", kept=0),
                "error": "circuit_breaker_active",
                "exclusionReason": "cache_circuit_breaker_active",
            },
        ],
        kept=2,
    )

    counts = build_board_outcome_counts(build_board_result_rows([report]))

    assert counts["boardsTotal"] == 2
    assert counts["boardsFetched"] == 1
    assert counts["boardsExcluded"] == 1
    assert counts["boardsSkippedByBreaker"] == 1
    assert counts["boardsFailed"] == 0


def test_merge_board_state_keeps_breaker_failure_visible() -> None:
    report = _family(
        [
            _detail(GOOD, kept=2),
            {
                **_detail(BAD, status="excluded", kept=0),
                "error": "circuit_breaker_active",
                "exclusionReason": "cache_circuit_breaker_active",
            },
        ],
        kept=2,
    )
    state = {
        GOOD: {"lastStatus": "ok", "lastKeptCount": 2, "consecutiveFailures": 0},
        BAD: {
            **_quarantined(),
            "lastStatus": "excluded",
            "lastError": "HTTP 404 for board",
        },
    }

    rows = merge_board_state_health(build_board_result_rows([report]), state)

    assert rows[0]["health"] == "healthy"
    assert rows[1]["health"] == "broken"
    assert rows[1]["lastError"] == "HTTP 404 for board"
    assert rows[1]["consecutiveFailures"] == 6


def test_provider_family_is_not_skipped_as_one_cache_unit() -> None:
    selected: list[tuple[str, SourceLoader]] = [
        ("bamboohr_boards", cast(SourceLoader, lambda **_: []))
    ]
    filtered, skipped = apply_incremental_cache_exclusions(
        selected,
        incremental_cache_enabled=True,
        force_refresh_all=False,
        source_state_rows={"bamboohr_boards": _quarantined()},
        get_incremental_cache_decision=lambda *args, **kwargs: {
            "cacheDecision": "cooldown_skip",
            "cacheDecisionReason": "circuit_breaker_active",
        },
        build_excluded_source_report=lambda name, reason: {"name": name, "reason": reason},
        source_report_meta={"bamboohr_boards": {"adapter": "bamboohr"}},
    )

    assert [name for name, _ in filtered] == ["bamboohr_boards"]
    assert skipped == []


def test_report_keeps_family_aggregate_and_adds_board_surface() -> None:
    report = _family(
        [
            _detail(GOOD, kept=3),
            _detail(BAD, status="error", kept=0, error="HTTP 404 for board", http_status=404),
        ],
        kept=3,
    )
    board_rows = build_board_result_rows([report])
    counts = build_board_outcome_counts(board_rows)
    summary = {"sourceCount": 1, "boardOutcomeCounts": counts}

    normalized = normalize_fetch_report_payload(
        {
            "summary": summary,
            "sources": [report],
            "sourceFamilies": [report],
            "boardResults": board_rows,
            "boardHealth": derive_source_health(board_rows),
        }
    )

    assert normalized["sources"][0]["name"] == FAMILY
    assert normalized["summary"]["sourceCount"] == 1
    assert normalized["summary"]["boardOutcomeCounts"] == counts
    assert len(normalized["boardResults"]) == 2
    assert normalized["boardResults"][0]["parentSource"] == FAMILY
    assert normalized["boardResults"][0]["resultScope"] == "board"
    assert normalized["boardHealth"]["totalSources"] == 2
    assert normalized["boardHealth"]["failedSources"] == 1
