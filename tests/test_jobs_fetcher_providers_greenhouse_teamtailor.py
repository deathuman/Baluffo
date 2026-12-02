"""Tests for jobs fetcher providers Greenhouse and Teamtailor runtime behavior."""

import json
from unittest import mock

import pytest

from src import jobs_fetcher as jf
from src.exceptions import AdapterValidationError
from src.jobs import registry as jobs_registry
from tests.helpers.job_fixtures import _fixture


def test_normalize_source_report_row_preserves_structured_details_and_site_changed_urls() -> None:
    row = jf.normalize_source_report_row(
        {
            "name": "lever_sources",
            "status": "ok",
            "browserEscalationEligible": True,
            "browserEscalationEligibilityReason": "js_required",
            "browserEscalationEnabled": True,
            "details": [
                {
                    "adapter": "lever",
                    "studio": "Jagex",
                    "name": "Jagex (Lever)",
                    "status": "ok",
                    "fetchedCount": 3,
                    "keptCount": 2,
                    "durationMs": 123,
                    "fetchMs": 100,
                    "parseMs": 23,
                    "error": "",
                    "slug": "jagex",
                    "providerUrl": "https://jobs.lever.co/jagex",
                    "browserEscalationEligible": False,
                    "browserEscalationEnabled": True,
                }
            ],
        }
    )
    assert row["browserEscalationEligible"] is True
    assert row["browserEscalationEligibilityReason"] == "js_required"
    assert row["browserEscalationEnabled"] is True
    details = row.get("details")
    assert isinstance(details, list)
    assert isinstance(details[0], dict)
    assert details[0]["name"] == "Jagex (Lever)"
    assert int(details[0]["keptCount"]) == 2
    assert int(details[0]["durationMs"]) == 123
    assert int(details[0]["fetchMs"]) == 100
    assert int(details[0]["parseMs"]) == 23
    assert details[0]["slug"] == "jagex"
    assert details[0]["providerUrl"] == "https://jobs.lever.co/jagex"
    assert details[0]["browserEscalationEligible"] is False
    assert details[0]["browserEscalationEnabled"] is True

    site_changed = jf.normalize_source_report_row(
        {
            "name": "greenhouse_boards",
            "status": "ok",
            "adapter": "greenhouse",
            "failureBucket": "site_changed",
            "providerUrl": "https://boards-api.greenhouse.io/v1/boards/guerrillagames/jobs?content=true",
        }
    )
    assert (
        str(site_changed.get("providerUrl") or "")
        == "https://boards-api.greenhouse.io/v1/boards/guerrillagames/jobs?content=true"
    )

    non_site_changed = jf.normalize_source_report_row(
        {
            "name": "greenhouse_boards",
            "status": "ok",
            "adapter": "greenhouse",
            "failureBucket": "needs_review",
            "providerUrl": "https://boards-api.greenhouse.io/v1/boards/guerrillagames/jobs?content=true",
        }
    )
    assert "providerUrl" not in non_site_changed


def test_run_greenhouse_boards_source_with_fixture() -> None:
    payload = _fixture("greenhouse_guerrilla_jobs.json")
    previous = list(jobs_registry.STUDIO_SOURCE_REGISTRY)
    jobs_registry.STUDIO_SOURCE_REGISTRY = [
        {
            "name": "Guerrilla Games",
            "studio": "Guerrilla Games",
            "adapter": "greenhouse",
            "slug": "guerrilla-games",
            "enabledByDefault": True,
        }
    ]

    try:
        with mock.patch.object(
            jobs_registry, "STUDIO_SOURCE_REGISTRY", list(jobs_registry.STUDIO_SOURCE_REGISTRY)
        ):

            def fake_fetch(url: str, _: int) -> str:
                assert url.split("/", 3)[2] == "boards-api.greenhouse.io"
                assert "guerrilla-games" in url
                return payload

            rows = jf.run_greenhouse_boards_source(
                fetch_text=fake_fetch, timeout_s=5, retries=0, backoff_s=0
            )
            assert len(rows) == 2
            assert any("guerrilla-games/jobs/" in row["jobLink"] for row in rows)
    finally:
        jobs_registry.STUDIO_SOURCE_REGISTRY = previous


def test_run_greenhouse_boards_source_reports_filtered_rows_not_an_empty_board() -> None:
    payload = json.dumps(
        {
            "jobs": [
                {
                    "id": 1,
                    "title": "Spontaneous applications",
                    "absolute_url": "https://job-boards.greenhouse.io/sportygroup/jobs/1",
                },
                {
                    "id": 2,
                    "title": "Senior Accountant",
                    "absolute_url": "https://job-boards.greenhouse.io/sportygroup/jobs/2",
                },
                {
                    "id": 3,
                    "title": "Legal Counsel",
                    "absolute_url": "https://job-boards.greenhouse.io/sportygroup/jobs/3",
                },
            ]
        }
    )
    previous = list(jobs_registry.STUDIO_SOURCE_REGISTRY)
    jobs_registry.STUDIO_SOURCE_REGISTRY = [
        {
            "name": "Sporty Group",
            "studio": "Sporty Group",
            "adapter": "greenhouse",
            "slug": "sportygroup",
            "enabledByDefault": True,
        }
    ]

    try:
        with mock.patch.object(
            jobs_registry, "STUDIO_SOURCE_REGISTRY", list(jobs_registry.STUDIO_SOURCE_REGISTRY)
        ):
            rows = jf.run_greenhouse_boards_source(
                fetch_text=lambda _url, _timeout: payload,
                timeout_s=5,
                retries=0,
                backoff_s=0,
            )
    finally:
        jobs_registry.STUDIO_SOURCE_REGISTRY = previous

    assert rows == []
    detail = jf.SOURCE_DIAGNOSTICS["greenhouse_boards"]["details"][0]
    assert detail["rawCount"] == 3
    assert detail["fetchedCount"] == 3
    assert detail["keptCount"] == 0
    assert detail["droppedCount"] == 3
    assert detail["dropReasons"] == {"general_application": 1, "non_game_job": 2}


def test_run_greenhouse_boards_source_targets_one_board_by_host_and_tenant() -> None:
    payload = _fixture("greenhouse_guerrilla_jobs.json")
    previous = list(jobs_registry.STUDIO_SOURCE_REGISTRY)
    jobs_registry.STUDIO_SOURCE_REGISTRY = [
        {
            "name": "Guerrilla Games",
            "studio": "Guerrilla Games",
            "adapter": "greenhouse",
            "slug": "guerrilla-games",
            "host": "job-boards.greenhouse.io",
            "enabledByDefault": True,
        },
        {
            "name": "Kambi",
            "studio": "Kambi",
            "adapter": "greenhouse",
            "slug": "kambi",
            "host": "job-boards.eu.greenhouse.io",
            "enabledByDefault": True,
        },
    ]
    fetched: list[str] = []

    try:
        with mock.patch.object(
            jobs_registry, "STUDIO_SOURCE_REGISTRY", list(jobs_registry.STUDIO_SOURCE_REGISTRY)
        ):

            def fake_fetch(url: str, _: int) -> str:
                fetched.append(url)
                return payload

            rows = jf.run_greenhouse_boards_source(
                fetch_text=fake_fetch,
                timeout_s=5,
                retries=0,
                backoff_s=0,
                board_keys=frozenset({"job-boards.eu.greenhouse.io/kambi"}),
            )

            assert len(fetched) == 1
            assert fetched[0].split("/", 3)[2] == "boards.eu.greenhouse.io"
            assert "/kambi/jobs" in fetched[0]
            assert len(rows) == 2
    finally:
        jobs_registry.STUDIO_SOURCE_REGISTRY = previous


def test_run_greenhouse_boards_source_rejects_an_unregistered_board_selection() -> None:
    previous = list(jobs_registry.STUDIO_SOURCE_REGISTRY)
    jobs_registry.STUDIO_SOURCE_REGISTRY = [
        {
            "name": "Guerrilla Games",
            "studio": "Guerrilla Games",
            "adapter": "greenhouse",
            "slug": "guerrilla-games",
            "host": "job-boards.greenhouse.io",
            "enabledByDefault": True,
        }
    ]

    try:
        with mock.patch.object(
            jobs_registry, "STUDIO_SOURCE_REGISTRY", list(jobs_registry.STUDIO_SOURCE_REGISTRY)
        ):
            with pytest.raises(AdapterValidationError, match="no registered board matched"):
                jf.run_greenhouse_boards_source(
                    fetch_text=lambda _url, _timeout: "{}",
                    timeout_s=5,
                    retries=0,
                    backoff_s=0,
                    board_keys=frozenset({"job-boards.greenhouse.io/renamed-board"}),
                )
    finally:
        jobs_registry.STUDIO_SOURCE_REGISTRY = previous


def test_run_teamtailor_source_with_fixture() -> None:
    listing = _fixture("teamtailor_listing.html")
    detail = _fixture("teamtailor_job.html")

    def fake_fetch(url: str, _: int) -> str:
        if url == "https://career.paradoxplaza.com/jobs":
            return listing
        if "/jobs/" in url:
            return detail
        raise RuntimeError(f"Unexpected URL: {url}")

        rows = jf.run_teamtailor_sources_source(
            fetch_text=fake_fetch, timeout_s=5, retries=0, backoff_s=0
        )
        assert len(rows) >= 1
        assert any("career.paradoxplaza.com/jobs/" in row["jobLink"] for row in rows)
