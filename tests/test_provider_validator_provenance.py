"""Validator provenance: a tag is only asked about the URL that earned it.

Provider state is keyed by the board, not its endpoint. A validator earned from the US
Greenhouse host must not be sent to the EU host: a 304 there would complete the board
without ever reading what the migrated row now points at. Split from
``test_conditional_revalidation.py`` to stay inside the test line budget.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from src.jobs.adapters.plugins.provider_api import (
    dayforce,
    dover_runner,
    html_board,
    json_feed,
    oracle_hcm,
    phenom,
    teamtailor_runner,
)
from src.jobs.adapters.plugins.provider_api.lifecycle import (
    apply_provider_cache_decision,
    provider_revalidate_not_modified,
)
from src.jobs.state_source_state import update_source_state_rows

_PROVIDER_US = "https://boards-api.greenhouse.io/v1/boards/kambi/jobs?content=true"
_PROVIDER_EU = "https://boards.eu.greenhouse.io/v1/boards/kambi/jobs?content=true"


def _not_modified_probe(calls: list[str]) -> Any:
    def fake_revalidate(url: str, timeout_s: int, **kwargs: Any) -> dict[str, Any]:
        calls.append(url)
        return {"supported": True, "notModified": True, "statusCode": 304}

    return fake_revalidate


def test_a_validator_earned_on_the_us_host_is_not_sent_to_the_eu_endpoint() -> None:
    calls: list[str] = []
    report: dict[str, Any] = {"cacheDecision": "revalidate_only"}

    handled = provider_revalidate_not_modified(
        entry_report=report,
        url=_PROVIDER_EU,
        timeout_s=5,
        source_name="Kambi",
        source_state_rows={"Kambi": {"lastHttpEtag": '"us-tag"', "lastFetchUrl": _PROVIDER_US}},
        revalidate_url=_not_modified_probe(calls),
    )

    assert handled is False, "a foreign tag must not complete the EU board without reading it"
    assert calls == [], "the conditional request is not made with another endpoint's tag"
    assert report.get("status") != "excluded"


def test_a_validator_with_no_recorded_endpoint_is_not_trusted() -> None:
    calls: list[str] = []
    report: dict[str, Any] = {"cacheDecision": "revalidate_only"}

    handled = provider_revalidate_not_modified(
        entry_report=report,
        url=_PROVIDER_EU,
        timeout_s=5,
        source_name="Kambi",
        source_state_rows={"Kambi": {"lastHttpEtag": '"legacy-tag"'}},
        revalidate_url=_not_modified_probe(calls),
    )

    assert handled is False
    assert calls == [], "state predating the endpoint record is read in full once"


def test_a_provider_window_earned_at_another_endpoint_does_not_skip_the_read() -> None:
    fresh_state = {
        "Kambi": {
            "lastStatus": "ok",
            "lastSuccessAt": datetime.now(UTC).isoformat(),
            "lastKeptCount": 4,
            "lastFetchUrl": _PROVIDER_US,
        }
    }
    moved: dict[str, Any] = {}
    apply_provider_cache_decision(
        entry_report=moved,
        source_name="Kambi",
        adapter_name="greenhouse",
        source_state_rows=fresh_state,
        force_refresh_all=False,
        url=_PROVIDER_EU,
    )

    assert moved["cacheDecision"] == "run_now", "the US run's window cannot skip the EU read"
    assert moved["cacheDecisionReason"] == "provider_url_changed"

    same_url: dict[str, Any] = {}
    apply_provider_cache_decision(
        entry_report=same_url,
        source_name="Kambi",
        adapter_name="greenhouse",
        source_state_rows=fresh_state,
        force_refresh_all=False,
        url=_PROVIDER_US,
    )
    assert same_url["cacheDecisionReason"] != "provider_url_changed"


_FEED_URL = "https://example.com/feed.json"
_BOARD_URL = "https://example.com/jobs"
_DOVER_BOARD_URL = "https://app.dover.com/jobs/hatsu"
_DOVER_SLUG_URL = "https://app.dover.com/api/v1/careers-page-slug/hatsu"
_DOVER_JOBS_URL = "https://app.dover.com/api/v1/careers-page/client-1/jobs"
_ORACLE_BASE_URL = "https://acme.oraclecloud.com"
_TEAMTAILOR_URL = "https://acme.teamtailor.com/jobs"
_DAYFORCE_NAMESPACE = "acme"
_PHENOM_URL = "https://jobsearch.example.com/RTL/"


class _CacheDecisionReached(Exception):
    """Stops a runner once its cache decision has been recorded."""


def _cache_decision_url(monkeypatch: pytest.MonkeyPatch, module: Any, runner: Any) -> str:
    captured: dict[str, Any] = {}

    def fake_decision(**kwargs: Any) -> None:
        captured.update(kwargs)
        raise _CacheDecisionReached

    monkeypatch.setattr(module, "apply_provider_cache_decision", fake_decision)
    with pytest.raises(_CacheDecisionReached):
        runner()
    return str(captured.get("url") or "")


def test_json_feed_names_its_endpoint_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        json_feed, "registry_entries", lambda _key: [{"name": "Feed", "studio": "Studio"}]
    )

    def parse_payload(_payload: dict[str, object], _raw: Any, _text: str) -> list[dict[str, Any]]:
        return []

    def payload_count(_payload: Any, _rows: list[dict[str, Any]]) -> int:
        return 0

    def run() -> None:
        json_feed._run_json_feed_sources(
            adapter_name="json_feed",
            registry_adapter="json_feed_test",
            default_error="missing feed",
            parse_payload=parse_payload,
            build_url=lambda _source: _FEED_URL,
            payload_count=payload_count,
            fetch_text=lambda _url, _timeout: "{}",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert _cache_decision_url(monkeypatch, json_feed, run) == _FEED_URL


def test_html_board_names_its_board_url_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        html_board, "registry_entries", lambda _key: [{"name": "Board", "studio": "Studio"}]
    )

    def run() -> None:
        html_board._run_html_board_sources(
            adapter_name="html_board",
            registry_adapter="html_board_test",
            default_error="missing board",
            parse_html=lambda _html, _url, _studio: [],
            build_url=lambda _source: _BOARD_URL,
            fetch_text=lambda _url, _timeout: "",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert _cache_decision_url(monkeypatch, html_board, run) == _BOARD_URL


def test_dover_names_its_slug_lookup_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = {"name": "Dover", "studio": "Studio", "board_url": _DOVER_BOARD_URL}
    monkeypatch.setattr(dover_runner, "registry_entries", lambda _key: [source])
    expected = dover_runner.dover_source_slug_url(source)

    def run() -> None:
        dover_runner._run_dover_sources(
            fetch_text=lambda _url, _timeout: "{}",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert expected == _DOVER_SLUG_URL
    assert _cache_decision_url(monkeypatch, dover_runner, run) == expected


def test_oracle_hcm_names_its_requisitions_url_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source: dict[str, object] = {
        "name": "Oracle",
        "studio": "Studio",
        "base_url": _ORACLE_BASE_URL,
    }
    monkeypatch.setattr(oracle_hcm, "registry_entries", lambda _key: [source])
    expected = oracle_hcm._oracle_hcm_requisitions_url(source)

    def run() -> None:
        oracle_hcm.run_oracle_hcm_sources_source(
            fetch_text=lambda _url, _timeout: "{}",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert expected.startswith(_ORACLE_BASE_URL)
    assert _cache_decision_url(monkeypatch, oracle_hcm, run) == expected


def test_teamtailor_names_its_listing_url_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = {"name": "Teamtailor", "studio": "Studio", "listing_url": _TEAMTAILOR_URL}
    monkeypatch.setattr(teamtailor_runner, "registry_entries", lambda _key: [source])

    def run() -> None:
        teamtailor_runner._run_teamtailor_sources(
            fetch_text=lambda _url, _timeout: "",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert _cache_decision_url(monkeypatch, teamtailor_runner, run) == _TEAMTAILOR_URL


def test_dayforce_names_its_search_url_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source: dict[str, object] = {
        "name": "Dayforce",
        "studio": "Studio",
        "client_namespace": _DAYFORCE_NAMESPACE,
    }
    monkeypatch.setattr(dayforce, "registry_entries", lambda _key: [source])
    expected = dayforce._search_url(_DAYFORCE_NAMESPACE)

    def run() -> None:
        dayforce.run_dayforce_sources_source(
            fetch_text=lambda _url, _timeout: "{}",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert _cache_decision_url(monkeypatch, dayforce, run) == expected


def test_phenom_names_its_search_url_to_the_cache_decision(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source: dict[str, object] = {
        "name": "Phenom",
        "studio": "Studio",
        "listing_url": _PHENOM_URL,
    }
    monkeypatch.setattr(phenom, "registry_entries", lambda _key: [source])
    expected = phenom._search_url_for_source(source)

    def run() -> None:
        phenom.run_phenom_sources_source(
            fetch_text=lambda _url, _timeout: "",
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
        )

    assert expected == _PHENOM_URL + "search/"
    assert _cache_decision_url(monkeypatch, phenom, run) == expected


def test_a_two_step_board_keeps_its_lookup_url_as_the_cache_identity() -> None:
    rows = update_source_state_rows(
        source_state_rows={},
        source_reports=[
            {
                "name": "Dover",
                "adapter": "dover",
                "status": "ok",
                "providerUrl": _DOVER_JOBS_URL,
                "sourceUrl": _DOVER_SLUG_URL,
                "httpEtag": '"jobs-tag"',
                "keptCount": 2,
            }
        ],
        canonical_rows=[],
        finished_at=datetime.now(UTC).isoformat(),
        circuit_breaker_failures=3,
        circuit_breaker_cooldown_minutes=720,
    )

    assert rows["Dover"]["lastFetchUrl"] == _DOVER_JOBS_URL, "the tag stays with the jobs read"
    assert rows["Dover"]["sourceUrl"] == _DOVER_SLUG_URL

    same_board: dict[str, Any] = {}
    apply_provider_cache_decision(
        entry_report=same_board,
        source_name="Dover",
        adapter_name="dover",
        source_state_rows=rows,
        force_refresh_all=False,
        url=_DOVER_SLUG_URL,
    )
    assert same_board["cacheDecisionReason"] != "provider_url_changed"

    moved_board: dict[str, Any] = {}
    apply_provider_cache_decision(
        entry_report=moved_board,
        source_name="Dover",
        adapter_name="dover",
        source_state_rows=rows,
        force_refresh_all=False,
        url="https://app.dover.com/api/v1/careers-page-slug/renamed",
    )
    assert moved_board["cacheDecision"] == "run_now"
    assert moved_board["cacheDecisionReason"] == "provider_url_changed"
