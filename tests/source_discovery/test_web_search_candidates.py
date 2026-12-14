from __future__ import annotations

from typing import Any

import pytest

import src.source_discovery.directory_fetch as directory_fetch
import src.source_discovery.web_search_candidates as web_candidates
from src.source_discovery import web_search_config
from src.source_discovery.directory_page_recovery import http_recovery_request_from_context
from src.source_discovery.page_outcomes import FetchedPageContext
from src.url_hosts import url_host_matches_domain
from tests.helpers.temp_paths import workspace_tmpdir

from ._helpers import web_audit_rows


@pytest.mark.parametrize(
    ("url", "adapter", "expected_key", "expected_value"),
    [
        (
            "https://api.smartrecruiters.com/v1/companies/Ubisoft/postings",
            "smartrecruiters",
            "company_id",
            "Ubisoft",
        ),
        (
            "https://apply.workable.com/supergiant-games/",
            "workable",
            "account",
            "supergiant-games",
        ),
        ("https://example.recruitee.com/o/designer", "recruitee", "subdomain", "example"),
        (
            "https://example.pinpointhq.com/postings/123",
            "pinpoint",
            "api_url",
            "https://example.pinpointhq.com/postings.json",
        ),
        (
            "https://example.teamtailor.com/jobs/123-gameplay",
            "teamtailor",
            "listing_url",
            "https://example.teamtailor.com/jobs",
        ),
        (
            "https://jobs.ashbyhq.com/example-studio/job/123",
            "ashby",
            "board_url",
            "https://jobs.ashbyhq.com/examplestudio",
        ),
        (
            "https://example.jobs.personio.de/job/123",
            "personio",
            "feed_url",
            "https://example.jobs.personio.de/xml",
        ),
        (
            "https://tencent.wd1.myworkdayjobs.com/en-US/timi_careers?q=game",
            "workday",
            "listing_url",
            "https://tencent.wd1.myworkdayjobs.com/en-US/timi_careers?q=game",
        ),
    ],
)
def test_infer_web_candidate_covers_provider_url_shapes(
    url: str, adapter: str, expected_key: str, expected_value: str
) -> None:
    row = web_candidates.infer_web_candidate(
        url,
        "Example Studio",
        nl_priority=True,
        discovery_method="web_search",
    )

    assert row is not None
    assert row["adapter"] == adapter
    assert row[expected_key] == expected_value
    assert row["nlPriority"] is True
    assert row["discoveryStage"] == "web_provider"


def test_infer_web_candidate_rejects_invalid_unknown_and_empty_provider_tokens() -> None:
    assert (
        web_candidates.infer_web_candidate("https://example.com/jobs", "Example", nl_priority=False)
        is None
    )
    assert web_candidates.infer_web_candidate("not a url", "Example", nl_priority=False) is None
    assert (
        web_candidates.infer_web_candidate(
            "https://jobs.ashbyhq.com/", "Example", nl_priority=False
        )
        is None
    )
    assert (
        web_candidates.infer_web_candidate(
            "https://tencent.wd1.myworkdayjobs.com/", "Example", nl_priority=False
        )
        is None
    )


def test_http_recovery_request_preserves_web_shape_and_validation() -> None:
    request = http_recovery_request_from_context(
        FetchedPageContext(
            page_url=" https://studio.example/jobs ",
            html="<html></html>",
            studio="Studio",
            nl_priority=True,
            discovery_method="web_search",
            payload={"nlPriority": True},
            recovery_key="seed-key",
        )
    )

    assert request is not None
    assert request.key == "seed-key"
    assert request.adapter == "web_search"
    assert request.discovery_method == "web_search"
    assert request.name == "Studio"
    assert request.studio == "Studio"
    assert request.page_url == "https://studio.example/jobs"
    assert request.html == "<html></html>"
    assert request.payload == {"nlPriority": True}
    assert (
        http_recovery_request_from_context(
            FetchedPageContext(
                page_url="not a url",
                html="",
                studio="Studio",
                nl_priority=False,
                discovery_method="web_search",
            )
        )
        is None
    )


def test_web_browser_recovery_append_preserves_shape_and_skips_incomplete_rows() -> None:
    rows: list[dict[str, object]] = []

    web_candidates._append_browser_recovery_candidate(
        rows,
        url=" https://studio.example/jobs ",
        studio="Studio",
        nl_priority=True,
        discovery_method="web_search",
        reason_detail="js_shell",
        error="",
    )
    web_candidates._append_browser_recovery_candidate(
        rows,
        url="",
        studio="Studio",
        nl_priority=True,
        discovery_method="web_search",
        reason_detail="js_shell",
    )

    assert rows == [
        {
            "name": "Studio (Browser Recovery)",
            "studio": "Studio",
            "company": "Studio",
            "url": "https://studio.example/jobs",
            "sourceDirectoryEntryUrl": "https://studio.example/jobs",
            "nlPriority": True,
            "discoveryMethod": "web_search",
            "adapter": "web_search",
            "reasonDetail": "js_shell",
            "error": "",
        }
    ]


def test_build_web_search_queries_skips_blank_seeds_adds_site_queries_and_caps_results() -> None:
    seeds = [
        {"studio": ""},
        {
            "studio": "Example Studio",
            "careersUrl": "https://jobs.example.com/careers",
        },
        {"studio": "Second Studio"},
    ]

    queries = web_candidates.build_web_search_queries(seeds, max_queries=20)
    capped = web_candidates.build_web_search_queries(seeds, max_queries=2)

    assert all(query for query, _seed in queries)
    assert queries[0][0] == "Example Studio site:jobs.example.com jobs"
    assert any(query == "Example Studio careers game studio" for query, _seed in queries)
    assert len(capped) == 2
    assert {seed["studio"] for _query, seed in capped} == {"Example Studio"}


def test_infer_provider_candidates_from_html_combines_page_url_and_embedded_urls() -> None:
    rows = web_candidates.infer_provider_candidates_from_html(
        "https://example.teamtailor.com/jobs",
        "<script>const api = 'https://api.lever.co/v0/postings/example?mode=json';</script>",
        studio="Example Studio",
        nl_priority=False,
        discovery_method="seed_careers_page",
    )

    adapters = {row["adapter"] for row in rows}
    assert "teamtailor" in adapters
    assert "lever" in adapters
    assert all("careers_page" in row["evidenceTypes"] for row in rows)


def test_web_audit_seed_careers_records_fetch_failures(monkeypatch) -> None:
    def fake_fetch_directory_pages(*_args, **_kwargs):
        return [
            {
                "ok": False,
                "failure": {
                    "name": "https://example.com/careers",
                    "adapter": "seed_careers_page",
                    "error": "timeout",
                },
            }
        ]

    monkeypatch.setattr(directory_fetch, "fetch_directory_pages", fake_fetch_directory_pages)

    providers, static_rows, failures = web_audit_rows(
        name="web-audit-seed-fetch-failure",
        studio_seeds=[
            {
                "studio": "Example Studio",
                "careersUrl": "https://example.com/careers",
            }
        ],
        fetcher=lambda *_args: "",
        include_seed_careers=True,
        include_web_search=False,
    )

    assert providers == []
    assert static_rows == []
    assert failures == [
        {
            "name": "https://example.com/careers",
            "adapter": "seed_careers_page",
            "error": "timeout",
        }
    ]


def test_seed_careers_page_readiness_preserves_fetch_jobs_and_provenance(monkeypatch) -> None:
    seen_page_jobs = []

    def fake_fetch_directory_pages(_timeout_s, page_jobs, **_kwargs):
        seen_page_jobs.extend(page_jobs)
        job = page_jobs[0]
        return [
            {
                "ok": True,
                "url": job["url"],
                "payload": job["payload"],
                "text": "<script>const board='https://jobs.lever.co/example-studio';</script>",
            }
        ]

    monkeypatch.setattr(directory_fetch, "fetch_directory_pages", fake_fetch_directory_pages)

    providers, static_rows, failures = web_audit_rows(
        name="web-audit-seed-readiness",
        studio_seeds=[
            {
                "studio": "Example Studio",
                "careersUrl": "https://example.com/careers",
                "nlPriority": True,
            }
        ],
        fetcher=lambda *_args: "",
        include_seed_careers=True,
        include_web_search=False,
    )

    assert seen_page_jobs == [
        {
            "url": "https://example.com/careers",
            "payload": {"studio": "Example Studio", "nlPriority": True},
            "name": "https://example.com/careers",
            "adapter": "seed_careers_page",
            "failureStage": "page_fetch",
        }
    ]
    assert static_rows == []
    assert failures == []
    assert len(providers) == 1
    assert providers[0]["adapter"] == "lever"
    assert providers[0]["discoveryMethod"] == "seed_careers_page"
    assert providers[0]["discoveryStage"] == "web_provider"


def test_web_audit_web_search_records_search_and_page_fetch_failures(
    monkeypatch,
) -> None:
    providers, static_rows, failures = web_audit_rows(
        name="web-audit-search-failure",
        studio_seeds=[{"studio": "Example Studio"}],
        fetcher=lambda *_args: (_ for _ in ()).throw(RuntimeError("search blocked")),
        include_seed_careers=False,
        include_web_search=True,
        max_queries=1,
    )

    assert providers == []
    assert static_rows == []
    assert failures == [
        {
            "name": "Example Studio careers game studio",
            "adapter": "web_search",
            "error": "search blocked",
            "stage": "search",
        }
    ]

    def fake_fetch(url: str, _timeout: int) -> str:
        if url_host_matches_domain(url, "duckduckgo.com"):
            return '<a href="https://example.com/careers">Careers</a>'
        raise AssertionError(f"unexpected direct fetch: {url}")

    def fake_fetch_directory_pages(*_args, **_kwargs):
        return [
            {
                "ok": False,
                "failure": {
                    "name": "https://example.com/careers",
                    "adapter": "web_search",
                    "error": "page failed",
                },
            }
        ]

    monkeypatch.setattr(directory_fetch, "fetch_directory_pages", fake_fetch_directory_pages)

    providers, static_rows, failures = web_audit_rows(
        name="web-audit-page-fetch-failure",
        studio_seeds=[{"studio": "Example Studio"}],
        fetcher=fake_fetch,
        include_seed_careers=False,
        include_web_search=True,
        max_queries=1,
    )

    assert providers == []
    assert static_rows == []
    assert failures == [
        {
            "name": "https://example.com/careers",
            "adapter": "web_search",
            "error": "page failed",
        }
    ]


def test_web_search_readiness_preserves_page_jobs_failures_and_provenance(monkeypatch) -> None:
    seen_page_jobs = []

    def fake_fetch(url: str, _timeout: int) -> str:
        if url_host_matches_domain(url, "duckduckgo.com"):
            return '<a href="https://example.com/careers">Careers</a>'
        raise AssertionError(f"unexpected direct fetch: {url}")

    def fake_fetch_directory_pages(_timeout_s, page_jobs, **_kwargs):
        seen_page_jobs.extend(page_jobs)
        job = page_jobs[0]
        return [
            {
                "ok": True,
                "url": job["url"],
                "payload": job["payload"],
                "text": "<script>const board='https://apply.workable.com/example-studio/';</script>",
            },
            {
                "ok": False,
                "failure": {
                    "name": "https://example.com/extra-careers",
                    "adapter": "web_search",
                    "error": "timeout",
                    "stage": "page_fetch",
                },
            },
        ]

    monkeypatch.setattr(directory_fetch, "fetch_directory_pages", fake_fetch_directory_pages)

    providers, static_rows, failures = web_audit_rows(
        name="web-audit-search-readiness",
        studio_seeds=[{"studio": "Example Studio", "nlPriority": True}],
        fetcher=fake_fetch,
        include_seed_careers=False,
        include_web_search=True,
        max_queries=1,
    )

    assert seen_page_jobs == [
        {
            "url": "https://example.com/careers",
            "payload": {"studio": "Example Studio", "nlPriority": True},
            "name": "https://example.com/careers",
            "adapter": "web_search",
            "failureStage": "page_fetch",
        }
    ]
    assert static_rows == []
    assert failures == [
        {
            "name": "https://example.com/extra-careers",
            "adapter": "web_search",
            "error": "timeout",
            "stage": "page_fetch",
        }
    ]
    assert len(providers) == 1
    assert providers[0]["adapter"] == "workable"
    assert providers[0]["discoveryMethod"] == "web_search"
    assert providers[0]["discoveryStage"] == "web_provider"


def test_web_search_provider_candidates_preserve_workable_hyphenated_account() -> None:
    providers = web_candidates.infer_provider_candidates_from_html(
        "https://www.jagex.com/careers",
        '<a href="https://jagex-limited.workable.com/j/8AFE9A3D16">View position</a>',
        studio="Jagex",
        nl_priority=False,
        discovery_method="web_search",
    )

    assert len(providers) == 1
    assert providers[0]["adapter"] == "workable"
    assert providers[0]["account"] == "jagex-limited"
    assert (
        providers[0]["api_url"]
        == "https://apply.workable.com/api/v1/widget/accounts/jagex-limited?details=true"
    )


def test_web_audit_web_search_uses_direct_provider_links_without_page_fetch(
    monkeypatch,
) -> None:
    seen_page_jobs = []

    def fake_fetch(url: str, _timeout: int) -> str:
        if url_host_matches_domain(url, "duckduckgo.com"):
            return '<a href="https://jobs.smartrecruiters.com/ExampleStudio/123">Role</a>'
        raise AssertionError(f"unexpected page fetch: {url}")

    def fake_fetch_directory_pages(_timeout_s, page_jobs, **_kwargs):
        seen_page_jobs.extend(page_jobs)
        return []

    monkeypatch.setattr(directory_fetch, "fetch_directory_pages", fake_fetch_directory_pages)

    providers, static_rows, failures = web_audit_rows(
        name="web-audit-direct-provider-link",
        studio_seeds=[{"studio": "Example Studio", "nlPriority": True}],
        fetcher=fake_fetch,
        include_seed_careers=False,
        include_web_search=True,
        max_queries=1,
    )

    assert seen_page_jobs == []
    assert static_rows == []
    assert failures == []
    assert len(providers) == 1
    assert providers[0]["adapter"] == "smartrecruiters"
    assert providers[0]["company_id"] == "ExampleStudio"


def test_search_challenge_page_is_not_counted_as_a_successful_search() -> None:
    with workspace_tmpdir("web-search-challenge") as root:
        artifact, _cache_hit = web_candidates.run_web_search_directory_audit(
            5,
            studio_seeds=[{"studio": "Example Studio"}],
            include_seed_careers=False,
            include_web_search=True,
            config={
                "webSearch": {
                    "activeAuditPath": str(root / "web-audit.json"),
                    "activeAuditTtlMinutes": 0,
                    "activeAuditRecoveryEnabled": False,
                }
            },
            fetcher=lambda *_args: (
                "<html><body><div class='anomaly-modal'>challenge</div></body></html>"
            ),
            max_queries=1,
        )

    summary = artifact["summary"]
    assert summary["webSearchChallenges"] == 1
    assert summary["webSearchSuccesses"] == 0
    assert summary["webLinksExtracted"] == 0
    assert artifact["failures"][0]["dropReason"] == "search_challenge"


def test_empty_search_page_is_not_counted_as_a_successful_search() -> None:
    with workspace_tmpdir("web-search-empty") as root:
        artifact, _cache_hit = web_candidates.run_web_search_directory_audit(
            5,
            studio_seeds=[{"studio": "Example Studio"}],
            include_seed_careers=False,
            include_web_search=True,
            config={
                "webSearch": {
                    "activeAuditPath": str(root / "web-audit.json"),
                    "activeAuditTtlMinutes": 0,
                    "activeAuditRecoveryEnabled": False,
                }
            },
            fetcher=lambda *_args: "<html></html>",
            max_queries=1,
        )

    assert artifact["summary"]["webSearchEmptyResults"] == 1
    assert artifact["summary"]["webSearchSuccesses"] == 0
    assert artifact["failures"][0]["dropReason"] == "search_empty_results"


def test_build_web_search_queries_uses_the_recheck_website_host() -> None:
    queries = web_candidates.build_web_search_queries(
        [{"studio": "Example Studio", "website": "https://www.example.com/about"}],
        max_queries=4,
    )

    assert queries[0][0] == "Example Studio site:www.example.com jobs"


def test_web_search_seed_rotation_wraps_and_advances(tmp_path) -> None:
    cursor_path = tmp_path / "cursor.json"
    seeds = [{"studio": name} for name in ("A", "B", "C")]

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(web_search_config.config_module, "WEB_SEARCH_SEED_CURSOR_PATH", cursor_path)
        assert web_search_config.load_web_search_seed_offset(3) == 0
        web_search_config.save_web_search_seed_offset(2, 3, previous_offset=0)
        assert web_search_config.load_web_search_seed_offset(3) == 2
        assert web_search_config.load_web_search_seed_offset(3, freshness_minutes=60) == 0
        assert [seed["studio"] for seed in web_search_config.rotate_studio_seeds(seeds, 2)] == [
            "C",
            "A",
            "B",
        ]


def test_merge_web_browser_recovery_batch_marks_rescued_failures() -> None:
    from src.source_discovery.browser_recovery import (
        BrowserRecoveryAnalysis,
        BrowserRecoveryBatch,
    )

    artifact: dict[str, Any] = {
        "summary": {"failures": 1},
        "failures": [
            {
                "adapter": "web_search",
                "stage": "page_fetch",
                "url": "https://studio.example/",
                "error": "Client error '403 Forbidden'",
            }
        ],
    }
    batch = BrowserRecoveryBatch(
        selected=[],
        processed=set(),
        started=0.0,
        fetch_results=[],
        analysis=BrowserRecoveryAnalysis(all_candidates=[], rendered_probe_results=[]),
        probe_candidates=[],
        probe_results=[],
        rescued_urls=["https://studio.example/"],
    )

    web_candidates._merge_web_browser_recovery_batch(artifact, batch, [])

    assert artifact["failures"][0]["resolvedByBrowser"] is True
    assert artifact["summary"]["failuresResolvedByBrowser"] == 1
