"""Validator provenance: a tag is only asked about the URL that earned it.

Provider state is keyed by the board, not its endpoint. A validator earned from the US
Greenhouse host must not be sent to the EU host: a 304 there would complete the board
without ever reading what the migrated row now points at. Split from
``test_conditional_revalidation.py`` to stay inside the test line budget.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from src.jobs.adapters.plugins.provider_api.lifecycle import (
    apply_provider_cache_decision,
    provider_revalidate_not_modified,
)

_PROVIDER_US = "https://boards-api.greenhouse.io/v1/boards/kambi/jobs?content=true"
_PROVIDER_EU = "https://boards-api.eu.greenhouse.io/v1/boards/kambi/jobs?content=true"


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
