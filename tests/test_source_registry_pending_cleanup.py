"""Pending cleanup classification, chain merge and card/browser re-probe rules."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.source_registry_pending_cleanup import (
    WEAK_STATIC_DEAD_IDS,
    WEAK_STATIC_REPROBE_IDS,
    build_pending_cleanup_plan,
    build_same_studio_chains,
    classify_weak_probe,
    load_weak_probes_csv,
    reprobe_weak_static_page,
    reprobe_weak_static_pages,
)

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


def _static(url: str, **overrides: Any) -> dict[str, Any]:
    row_id = f"static:listing_url:{url}"
    return {
        "id": row_id,
        "adapter": "static",
        "name": "Studio",
        "studio": "Studio",
        "listing_url": url,
        "careersUrl": url,
        "registryState": "pending",
        **overrides,
    }


def test_weak_probe_classification_distinguishes_healthy_from_dead_and_reprobe() -> None:
    assert classify_weak_probe("200", 0) == "empty_healthy"
    assert classify_weak_probe("200", 3) == "reprobe"
    assert classify_weak_probe("202", 0) == "review"
    assert classify_weak_probe("", 0) == "review"
    assert classify_weak_probe(None, 0) == "review"
    for status in ("404", "403", "421", "500", "503", "302", "0"):
        assert classify_weak_probe(status, 0) == "retire", status
    assert classify_weak_probe("404", 1, control_ok=False) == "review"
    assert classify_weak_probe("200", 0, control_ok=False) == "empty_healthy"


def test_weak_static_reprobe_ids_match_the_audit_snapshot() -> None:
    assert len(WEAK_STATIC_REPROBE_IDS) == 41
    audit = Path(".state/audit-2026-12-18/retire_candidates.csv")
    if not audit.exists():
        return
    probes = load_weak_probes_csv(audit)
    expected = frozenset(
        row_id
        for row_id, probe in probes.items()
        if classify_weak_probe(probe["http"], probe["jobs"]) == "reprobe"
    )
    assert WEAK_STATIC_REPROBE_IDS == expected


def test_chain_merge_prefers_live_non_weak_page_and_keeps_one_url() -> None:
    weak = _static(
        "https://studio.example/jobs",
        jobsFound=0,
        weakSignal=True,
        pendingReason="sheet_directory",
    )
    live = _static(
        "https://studio.example/careers",
        jobsFound=4,
        lastProbedAt="2026-12-16T12:00:00+00:00",
        pendingReason="gamedevmap",
    )

    chains = build_same_studio_chains([weak, live])

    assert len(chains) == 1
    chain = chains[0]
    assert chain["canonicalId"] == live["id"]
    assert chain["removedIds"] == [weak["id"]]
    assert chain["duplicateIds"] == [weak["id"]]


def test_shared_ats_roots_exact_duplicates_and_active_rows_are_not_merged() -> None:
    shared = [
        _static("https://alpha.bamboohr.com/careers"),
        _static("https://beta.bamboohr.com/careers"),
    ]
    exact = [_static("https://studio.example/careers"), _static("https://studio.example/careers/")]
    active_duplicate = [
        _static("https://other.example/careers"),
        _static("https://other.example/careers/jobs"),
    ]

    assert build_same_studio_chains(shared) == []
    assert build_same_studio_chains(exact) == []
    assert build_same_studio_chains(active_duplicate, active_rows=[active_duplicate[0]]) == []


def test_dead_member_is_retired_and_not_reissued_as_a_merge_loser() -> None:
    dead_url = "https://www.paradoxinteractive.com/careers"
    dead = _static(dead_url, weakSignal=True, jobsFound=0)
    assert dead["id"] in WEAK_STATIC_DEAD_IDS
    live = _static("https://www.paradoxinteractive.com/career", jobsFound=3)
    state = {"active": [], "pending": [dead, live], "rejected": []}

    plan = build_pending_cleanup_plan(
        state,
        weak_probes={dead["id"]: {"http": "404", "jobs": 0, "url": dead_url}},
    )

    assert plan["counts"]["retire"] == 1
    assert plan["counts"]["merge_chains"] == 1
    assert plan["counts"]["merge_rows"] == 0
    assert plan["counts"]["merge_overlap_retire"] == 1
    assert plan["chains"][0]["canonicalId"] == live["id"]
    assert [row["id"] for row in plan["retireRows"]] == [dead["id"]]


def test_csv_weak_probes_load_only_weak_static_rows(tmp_path: Path) -> None:
    path = tmp_path / "retire_candidates.csv"
    path.write_text(
        "category,source_id,adapter,url,http,jobs,reason\n"
        "weak_static,row-a,static,https://a.example,200,0,sheet\n"
        "weak_static,row-b,static,https://b.example,404,2,sheet\n"
        "hidden_retired,row-c,static,https://c.example,,0,retired\n",
        encoding="utf-8",
    )

    probes = load_weak_probes_csv(path)

    assert set(probes) == {"row-a", "row-b"}
    assert classify_weak_probe(probes["row-a"]["http"], probes["row-a"]["jobs"]) == "empty_healthy"
    assert classify_weak_probe(probes["row-b"]["http"], probes["row-b"]["jobs"]) == "retire"


def test_reprobe_uses_the_card_extractor_for_past_jobs_pages() -> None:
    row = _static("https://studio.example/careers", jobsFound=2)

    result = reprobe_weak_static_page(row, fetch_html=lambda _url, _timeout: _JOB_CARDS_HTML)

    assert result["ok"] is True
    assert result["decision"] == "keep"
    assert result["jobs"] == 2
    assert result["method"] == "card_extractor"


def test_reprobe_falls_back_to_browser_when_http_is_blocked() -> None:
    row = _static("https://studio.example/careers", jobsFound=2)

    def blocked(_url: str, _timeout: int) -> str:
        raise RuntimeError("HTTP Error 403")

    result = reprobe_weak_static_page(
        row,
        fetch_html=blocked,
        try_browser=lambda _url, _timeout: (_JOB_CARDS_HTML, ""),
    )

    assert result["ok"] is True
    assert result["decision"] == "keep"
    assert result["method"] == "browser_card_extractor"
    assert result["jobs"] == 2


def test_reprobe_weak_static_pages_runs_a_batch_with_recorded_decisions() -> None:
    rows = [
        {"id": "static:listing_url:https://a.example/careers", "url": "https://a.example/careers"},
        {"id": "static:listing_url:https://b.example/careers", "url": "https://b.example/careers"},
    ]

    results = reprobe_weak_static_pages(
        rows, fetch_html=lambda url, _timeout: _JOB_CARDS_HTML if "a." in url else "<html></html>"
    )

    assert [(item["id"], item["decision"], item["jobs"]) for item in results] == [
        ("static:listing_url:https://a.example/careers", "keep", 2),
        ("static:listing_url:https://b.example/careers", "empty_healthy", 0),
    ]


def test_reprobe_200_with_zero_cards_is_empty_but_healthy() -> None:
    row = _static("https://studio.example/careers", jobsFound=2)

    result = reprobe_weak_static_page(
        row, fetch_html=lambda _url, _timeout: "<html><body>No jobs right now</body></html>"
    )

    assert result["ok"] is True
    assert result["decision"] == "empty_healthy"
    assert result["jobs"] == 0


@pytest.mark.skipif(
    not Path(".state/audit-2026-12-18/live_registry_exact.json").exists(),
    reason="live 2026-12-18 audit snapshot is not present",
)
def test_live_snapshot_plan_matches_audit_counts() -> None:
    root = Path(".state/audit-2026-12-18")
    snapshot = json.loads((root / "live_registry_exact.json").read_text(encoding="utf-8"))
    state = {
        "active": snapshot["active_all"],
        "pending": snapshot["pending_all"],
        "rejected": [],
    }
    probes = load_weak_probes_csv(root / "retire_candidates.csv")
    csv_retire_ids = {
        source_id
        for source_id, probe in probes.items()
        if classify_weak_probe(probe["http"], probe["jobs"]) == "retire"
    }
    assert csv_retire_ids == set(WEAK_STATIC_DEAD_IDS)

    plan = build_pending_cleanup_plan(state, weak_probes=probes)

    assert plan["counts"] == {
        "weak_static": 518,
        "retire": 45,
        "retire_pending": 45,
        "empty_healthy": 431,
        "reprobe": 41,
        "reprobe_pending": 38,
        "review": 1,
        "merge_chains": 117,
        "merge_chain_rows": 289,
        "merge_duplicate_rows": 172,
        "merge_rows": 161,
        "merge_overlap_retire": 11,
    }
