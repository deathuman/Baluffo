from __future__ import annotations

from types import SimpleNamespace

from src.source_discovery.directory_adapter_templates import (
    apply_directory_provenance,
    build_directory_static_candidate,
    build_known_directory_entry_candidate,
    empty_directory_scan_result,
    empty_scan_result_payload,
    run_directory_adapter_website_scan,
    run_directory_entry_selection_scan,
    run_directory_website_scan,
)
from tests.helpers.inline_discovery_builders import (
    make_source_discovery_test_directory_adapter_templates_381,
)
from tests.helpers.job_fixtures import _fixture_json
from tests.helpers.mutation import append_and_return


def test_build_directory_static_candidate_preserves_careers_url_shape() -> None:
    row = build_directory_static_candidate(
        studio="Example Studio",
        target_url="https://example.com/careers",
        nl_priority=True,
        website_only=False,
        name_suffix="Gameprog",
        discovery_method="gameprog",
        evidence_source="gameprog",
        evidence_types=["gameprog_directory"],
        source_directory="gameprog",
        source_directory_url="https://gameprog.it/",
        source_directory_entry_url="https://gameprog.it/studio/example",
        source_directory_location="Rome",
        careers_evidence_type="gameprog_careers_url",
        location_evidence_type="gameprog_location",
    )

    assert row["name"] == "Example Studio (Gameprog)"
    assert row["adapter"] == "static"
    assert row["listing_url"] == "https://example.com/careers"
    assert row["nlPriority"] is True
    assert row["enabledByDefault"] is False
    assert row["discoveryMethod"] == "gameprog"
    assert row["evidenceTypes"] == [
        "gameprog_directory",
        "gameprog_careers_url",
        "gameprog_location",
    ]
    assert row["sourceDirectory"] == "gameprog"
    assert row["sourceDirectoryLocation"] == "Rome"


def test_build_directory_static_candidate_preserves_website_only_shape() -> None:
    row = build_directory_static_candidate(
        studio="Example Studio",
        target_url="https://example.com/",
        nl_priority=False,
        website_only=True,
        name_suffix="Gamesmap",
        discovery_method="gamesmap",
        evidence_source="gamesmap",
        evidence_types=["gamesmap_directory", "gamesmap_category_match"],
        source_directory="gamesmap",
        source_directory_url="https://www.gamesmap.de/",
        source_directory_entry_url="https://www.gamesmap.de/en/company/example",
        source_directory_location="Hamburg",
        source_directory_categories=["Developer", "Developer"],
        manual_only=True,
        website_evidence_types=["gamesmap_website", "gamesmap_website_only"],
        location_evidence_type="gamesmap_location",
    )

    assert row["name"] == "Example Studio (Gamesmap)"
    assert row["adapter"] == "static"
    assert row["careersUrl"] == ""
    assert row["weakSignal"] is True
    assert row["manualOnly"] is True
    assert row["evidenceScore"] == 24
    assert row["evidenceTypes"] == [
        "gamesmap_directory",
        "gamesmap_category_match",
        "gamesmap_website",
        "gamesmap_website_only",
        "gamesmap_location",
    ]
    assert row["sourceDirectoryCategories"] == ["Developer"]


def test_apply_directory_provenance_preserves_candidate_and_adds_metadata() -> None:
    row = apply_directory_provenance(
        {
            "studio": "Example Studio",
            "adapter": "greenhouse",
            "careersUrl": "",
            "evidenceTypes": ["greenhouse"],
            "evidenceScore": 30,
        },
        evidence_source="gamesmap",
        evidence_types=["gamesmap_directory", "gamesmap_website_fetch"],
        source_directory="gamesmap",
        source_directory_url="https://www.gamesmap.de/",
        source_directory_entry_url="https://www.gamesmap.de/en/company/example",
        source_directory_location="Hamburg",
        source_directory_categories=["Developer"],
        careers_url_fallback="https://example.com/",
        evidence_score_floor=44,
    )

    assert row["adapter"] == "greenhouse"
    assert row["evidenceSource"] == "gamesmap"
    assert row["evidenceTypes"] == [
        "greenhouse",
        "gamesmap_directory",
        "gamesmap_website_fetch",
    ]
    assert row["evidenceScore"] == 44
    assert row["careersUrl"] == "https://example.com/"
    assert row["sourceDirectoryCategories"] == ["Developer"]


def test_build_known_directory_entry_candidate_prefers_provider_and_adds_metadata() -> None:
    def infer_provider(_url, studio, *, nl_priority, discovery_method):
        return {
            "name": studio,
            "studio": studio,
            "adapter": "greenhouse",
            "nlPriority": nl_priority,
            "discoveryMethod": discovery_method,
            "evidenceTypes": ["provider_url"],
            "evidenceScore": 28,
        }

    row = build_known_directory_entry_candidate(
        target_url="https://boards.greenhouse.io/example",
        studio="Example Studio",
        nl_priority=False,
        discovery_method="sheet_directory",
        discovery_stage="sheet_directory",
        evidence_source="sheet_directory",
        evidence_types=["sheet_directory", "sheet_row"],
        evidence_score=46,
        name_suffix="Sheet",
        enabled_by_default=None,
        weak_signal=False,
        extra_fields={
            "sourceDirectory": "sheet_directory",
            "sourceDirectoryEntryUrl": "https://boards.greenhouse.io/example",
        },
        infer_provider=infer_provider,
    )

    assert row["adapter"] == "greenhouse"
    assert row["discoveryStage"] == "sheet_directory"
    assert row["evidenceTypes"] == ["provider_url", "sheet_directory", "sheet_row"]
    assert row["evidenceScore"] == 46
    assert row["careersUrl"] == "https://boards.greenhouse.io/example"
    assert row["sourceDirectory"] == "sheet_directory"


def test_build_known_directory_entry_candidate_falls_back_to_static_shape() -> None:
    row = build_known_directory_entry_candidate(
        target_url="https://example.com/careers",
        studio="Example Studio",
        nl_priority=False,
        discovery_method="sheet_directory",
        discovery_stage="sheet_directory",
        evidence_source="sheet_directory",
        evidence_types=["sheet_directory", "sheet_roles_open_speculative"],
        evidence_score=18,
        name_suffix="Sheet",
        enabled_by_default=None,
        weak_signal=True,
        extra_fields={
            "sourceDirectory": "sheet_directory",
            "sourceDirectoryEntryUrl": "https://example.com/careers",
        },
        infer_provider=lambda *_args, **_kwargs: None,
    )

    assert row["name"] == "Example Studio (Sheet)"
    assert row["adapter"] == "static"
    assert "enabledByDefault" not in row
    assert row["weakSignal"] is True
    assert row["discoveryStage"] == "sheet_directory"
    assert row["sourceDirectory"] == "sheet_directory"


def test_empty_directory_scan_result_preserves_template_fields() -> None:
    failures = [{"adapter": "gameprog", "stage": "teams_fetch"}]
    summary = {"parsedRows": 0, "websiteFetchJobs": 0}
    batch_timing = {"teamsFetchMs": 2}

    row = empty_directory_scan_result(
        failures=failures,
        summary=summary,
        batch_timing=batch_timing,
        write_cache=False,
    )

    assert row == {
        "providerCandidates": [],
        "staticCandidates": [],
        "failures": failures,
        "summary": summary,
        "websiteFetchJobs": [],
        "browserRecoveryCandidates": [],
        "batchTiming": batch_timing,
        "writeCache": False,
    }


def test_empty_scan_result_payload_preserves_minimal_shape() -> None:
    failures = [{"adapter": "sheet_directory", "stage": "directory_index_fetch"}]
    batch_timing = {"csvFetchMs": 2}
    progress = {"complete": True, "cursor": 0, "completedUrlIdentities": []}

    row = empty_scan_result_payload(
        failures=failures,
        summary={"csvUrlAttempts": 3},
        progress=progress,
        batch_timing=batch_timing,
    )

    assert row == {
        "providerCandidates": [],
        "staticCandidates": [],
        "failures": failures,
        "summary": {"csvUrlAttempts": 3},
        "progress": progress,
        "batchTiming": batch_timing,
    }


def test_run_directory_website_scan_builds_fetch_jobs_and_merges_rows() -> None:
    captured_jobs: list[dict[str, object]] = []

    def fake_fetch_pages(_timeout_s, jobs, **_kwargs):
        captured_jobs.extend(jobs)
        return [
            {"url": "https://first.example.com", "payload": {"studio": "First"}},
            {"url": "https://second.example.com", "payload": {"studio": "Second"}},
        ]

    def analyze_result(result):
        if str(result["url"]) == "https://first.example.com":
            return {"providerCandidates": [{"adapter": "greenhouse", "studio": "First"}]}
        return {
            "failures": [{"adapter": "gameprog", "stage": "website_fetch"}],
            "fetchFailed": True,
        }

    batch_timing = {"parseMs": 1}
    row = run_directory_website_scan(
        5,
        entries=[
            {"studio": "First", "url": "https://first.example.com"},
            {"studio": "Second", "url": "https://second.example.com"},
        ],
        url_field="url",
        adapter="gameprog",
        failure_stage="website_fetch",
        fetcher=lambda *_args: "",
        fetch_pages=fake_fetch_pages,
        fetch_concurrency=3,
        per_host_concurrency=2,
        progress_label="Gameprog website fetch",
        analyze_result=analyze_result,
        enable_recovery=False,
        recovery_analyze_result=lambda _result, _request: {"providerCandidates": []},
        recovery_progress_label="Gameprog",
        unique_sources_fn=lambda rows: rows,
        batch_timing=batch_timing,
        summary={"parsedRows": 2, "eligibleRows": 2},
        progress_cursor=2,
        required_fields=("studio",),
    )

    assert [job["url"] for job in captured_jobs] == _fixture_json(
        "inline/source_discovery/test_directory_adapter_templates_276.json"
    )
    assert all(job["adapter"] == "gameprog" for job in captured_jobs)
    assert row["providerCandidates"] == [{"adapter": "greenhouse", "studio": "First"}]
    assert row["failures"] == [{"adapter": "gameprog", "stage": "website_fetch"}]
    assert row["summary"]["websiteFetchJobs"] == 2
    assert row["summary"]["websiteFetchFailures"] == 1
    assert row["progress"]["completedUrlIdentities"] == _fixture_json(
        "inline/source_discovery/test_directory_adapter_templates_276.json"
    )
    assert "websiteFetchMs" in batch_timing
    assert "candidateAnalysisMs" in batch_timing


def test_run_directory_website_scan_runs_recovery_and_skips_recovered_fallback() -> None:
    recovery_calls: list[list[object]] = []

    def fake_fetch_pages(_timeout_s, jobs, **_kwargs):
        return [{"url": job["url"], "payload": job["payload"]} for job in jobs]

    def analyze_result(_result):
        return {
            "recoveryRequests": [SimpleNamespace(key="recovered")],
            "fallbackStaticCandidates": [
                {"key": "recovered", "candidate": {"adapter": "static", "listing_url": "skip"}},
                {"key": "fallback", "candidate": {"adapter": "static", "listing_url": "keep"}},
            ],
            "badProviderInferences": 1,
        }

    def recovery_runner(_timeout_s, requests, **kwargs):
        recovery_calls.append(list(requests))
        assert kwargs["url_limit"] == 6
        return SimpleNamespace(
            provider_candidates=[],
            static_candidates=[{"adapter": "static", "listing_url": "recovered"}],
            browser_recovery_candidates=[{"url": "https://example.com"}],
            recovered_keys={"recovered"},
            summary={
                "recoveryFetchAttempts": 1,
                "recoveryPagesFetched": 1,
                "recoveredProviderCandidates": 0,
                "recoveredStaticCandidates": 1,
                "recoveryFailures": 0,
                "browserRecoveryCandidates": 1,
            },
            batch_timing={"recoveryFetchMs": 4},
        )

    batch_timing: dict[str, object] = {}
    row = run_directory_website_scan(
        5,
        entries=[{"websiteUrl": "https://example.com", "studio": "Example"}],
        url_field="websiteUrl",
        adapter="gamesmap",
        failure_stage="website_fetch",
        fetcher=lambda *_args: "",
        fetch_pages=fake_fetch_pages,
        fetch_concurrency=3,
        per_host_concurrency=2,
        progress_label="Gamesmap website fetch",
        analyze_result=analyze_result,
        enable_recovery=True,
        recovery_analyze_result=lambda _result, _request: {"staticCandidates": []},
        recovery_progress_label="Gamesmap",
        unique_sources_fn=lambda rows: rows,
        batch_timing=batch_timing,
        summary={"eligibleRows": 1},
        progress_cursor=1,
        recovery_runner=recovery_runner,
    )

    assert len(recovery_calls) == 1
    assert row["staticCandidates"] == [
        {"adapter": "static", "listing_url": "recovered"},
        {"adapter": "static", "listing_url": "keep"},
    ]
    assert row["browserRecoveryCandidates"] == [{"url": "https://example.com"}]
    assert row["summary"]["recoveredStaticCandidates"] == 1
    assert row["summary"]["browserRecoveryCandidates"] == 1
    assert row["summary"]["badProviderInferences"] == 1
    assert batch_timing["recoveryFetchMs"] == 4


def test_run_directory_adapter_website_scan_resolves_common_setup() -> None:
    captured: dict[str, object] = {}

    def fake_fetch_pages(_timeout_s, jobs, **kwargs):
        captured["jobs"] = list(jobs)
        captured["total"] = kwargs["total_concurrency"]
        captured["per_host"] = kwargs["per_host_concurrency"]
        return []

    row = run_directory_adapter_website_scan(
        5,
        cfg={"fetchConcurrency": 7, "perHostConcurrency": 2},
        entries=[],
        url_field="url",
        adapter="gameprog",
        failure_stage="website_fetch",
        fetcher=lambda *_args: "",
        fetch_pages=fake_fetch_pages,
        resolve_fetch_limits=lambda cfg: make_source_discovery_test_directory_adapter_templates_381(
            int, cfg
        ),
        progress_label="Gameprog website fetch",
        analyze_result=lambda _result: {},
        enable_recovery=True,
        recovery_analyze_result=lambda _result, _request: ([], []),
        recovery_progress_label="Gameprog",
        unique_sources_fn=lambda rows: rows,
        batch_timing={},
        summary={"eligibleRows": 0},
        progress_cursor=0,
        recovery_url_limit=3,
    )

    assert captured == {"jobs": [], "total": 7, "per_host": 2}
    assert row["summary"]["eligibleRows"] == 0
    assert row["summary"]["websiteFetchJobs"] == 0
    assert row["summary"]["recoveryFetchAttempts"] == 0
    assert row["progress"]["cursor"] == 0


def test_run_directory_entry_selection_scan_returns_empty_payload_without_selection() -> None:
    selection_calls: list[object] = []

    row = run_directory_entry_selection_scan(
        5,
        cfg={},
        parsed_entries=[],
        empty_result=lambda: {
            "providerCandidates": [],
            "staticCandidates": [],
            "failures": [{"stage": "parse"}],
            "summary": {"parsedRows": 0},
            "batchTiming": {"parseMs": 1},
        },
        select_entries=lambda entries: append_and_return(selection_calls, entries, {}),
        emit_selection_log=lambda _selected: None,
        url_field="url",
        adapter="gameprog",
        failure_stage="website_fetch",
        fetcher=lambda *_args: "",
        fetch_pages=lambda *_args, **_kwargs: [],
        resolve_fetch_limits=lambda _cfg: (1, 1),
        progress_label="Gameprog website fetch",
        analyze_result=lambda _result: {},
        enable_recovery=False,
        recovery_analyze_result=lambda _result, _request: ([], []),
        recovery_progress_label="Gameprog",
        unique_sources_fn=lambda rows: rows,
        batch_timing={},
        summary={"parsedRows": 0},
    )

    assert selection_calls == []
    assert row["failures"] == [{"stage": "parse"}]
    assert row["summary"] == {"parsedRows": 0}


def test_run_directory_entry_selection_scan_preserves_selected_rows_and_initial_state() -> None:
    logs: list[dict[str, object]] = []

    def fake_fetch_pages(_timeout_s, jobs, **_kwargs):
        return [
            {"url": job["url"], "payload": job["payload"], "ok": True, "text": ""} for job in jobs
        ]

    row = run_directory_entry_selection_scan(
        5,
        cfg={"fetchConcurrency": 4, "perHostConcurrency": 2},
        parsed_entries=[
            {"studio": "One", "url": "https://one.example/"},
            {"studio": "Two", "url": "https://two.example/"},
        ],
        empty_result=lambda: {},
        select_entries=lambda entries: {
            "homepageEntries": [entries[0]],
            "eligibleEntries": 1,
            "providerCandidates": [{"adapter": "greenhouse", "studio": "Direct"}],
            "summary": {"parsedRows": 2},
            "progressCursor": 1,
        },
        emit_selection_log=lambda selected: logs.append(dict(selected)),
        url_field="url",
        adapter="gameprog",
        failure_stage="website_fetch",
        fetcher=lambda *_args: "",
        fetch_pages=fake_fetch_pages,
        resolve_fetch_limits=lambda cfg: make_source_discovery_test_directory_adapter_templates_381(
            int, cfg
        ),
        progress_label="Gameprog website fetch",
        analyze_result=lambda _result: {
            "staticCandidates": [{"adapter": "static", "listing_url": "https://one.example/"}]
        },
        enable_recovery=False,
        recovery_analyze_result=lambda _result, _request: ([], []),
        recovery_progress_label="Gameprog",
        unique_sources_fn=lambda rows: rows,
        batch_timing={},
        summary={"teamsRows": 2},
        required_fields=("studio",),
        initial_failures=[{"stage": "index"}],
    )

    assert len(logs) == 1
    assert row["providerCandidates"] == [{"adapter": "greenhouse", "studio": "Direct"}]
    assert row["staticCandidates"] == [{"adapter": "static", "listing_url": "https://one.example/"}]
    assert row["failures"] == [{"stage": "index"}]
    assert row["summary"]["teamsRows"] == 2
    assert row["summary"]["parsedRows"] == 2
    assert row["summary"]["eligibleRows"] == 1
    assert row["progress"]["cursor"] == 1
    assert row["batchTiming"]["fetchConcurrency"] == 4
    assert row["batchTiming"]["perHostConcurrency"] == 2
    assert "candidateSelectionMs" in row["batchTiming"]
