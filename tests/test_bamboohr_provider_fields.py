from __future__ import annotations

import json
from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters import provider_structured_listing as provider_structured_listing_runner
from src.jobs.common.http import HttpStatusError
from tests.test_provider_migration import _bind_fake_deps, _FakeDeps


class _BytesResponse:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def __enter__(self) -> _BytesResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._payload


def test_bamboohr_provider_reads_ats_location_location_type_and_site_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps = _FakeDeps({})
    deps.set_registry_entries(
        "bamboohr",
        [
            {
                "name": "gamepoint.bamboohr.com (BambooHR)",
                "studio": "gamepoint.bamboohr.com",
                "adapter": "bamboohr",
                "listing_url": "https://gamepoint.bamboohr.com/careers",
                "enabledByDefault": True,
            }
        ],
    )
    _bind_fake_deps(monkeypatch, deps)
    payload = {
        "meta": {"totalCount": 3},
        "result": [
            {
                "id": "262",
                "jobOpeningName": "Senior Unity Technical Artist",
                "employmentStatusLabel": "Full-Time",
                "location": {"city": None, "state": None},
                "atsLocation": {
                    "country": "Poland",
                    "state": None,
                    "province": "Malopolskie",
                    "city": "Krakow",
                },
                "isRemote": None,
                "locationType": "1",
            },
            {
                "id": "263",
                "jobOpeningName": "Game Facilitator",
                "employmentStatusLabel": "Part-Time",
                "location": {"city": "Culver City", "state": "California"},
                "atsLocation": {"country": None, "state": None, "province": None, "city": None},
                "isRemote": None,
                "locationType": "0",
            },
            {
                "id": "264",
                "jobOpeningName": "Game Designer",
                "employmentStatusLabel": "Contractor",
                "location": {"city": None, "state": None},
                "atsLocation": {
                    "country": "Canada",
                    "state": "Ontario",
                    "province": None,
                    "city": "London",
                },
                "isRemote": None,
                "locationType": "2",
            },
        ],
    }

    def fake_urlopen(request: Any, timeout: int) -> _BytesResponse:
        assert timeout == 5
        assert request.full_url == "https://gamepoint.bamboohr.com/careers/list"
        return _BytesResponse(json.dumps(payload).encode("utf-8"))

    def fake_fetch(url: str, _timeout: int) -> str:
        assert url == "https://gamepoint.bamboohr.com/careers"
        return (
            "<html><head><meta property='og:site_name' content='GamePoint'></head>"
            "<body><main id='root'></main></body></html>"
        )

    monkeypatch.setattr(provider_structured_listing_runner, "urlopen", fake_urlopen)

    rows = provider_api.run_bamboohr_sources_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    by_id = {row["sourceJobId"]: row for row in rows}
    assert by_id["bamboohr:262"]["company"] == "GamePoint"
    assert by_id["bamboohr:262"]["city"] == "Krakow"
    assert by_id["bamboohr:262"]["country"] == "PL"
    assert by_id["bamboohr:262"]["workType"] == "Remote"
    assert by_id["bamboohr:262"]["locationSummary"] == "Krakow, Malopolskie, PL"
    assert by_id["bamboohr:263"]["workType"] == "Onsite"
    assert by_id["bamboohr:263"]["city"] == "Culver City"
    assert by_id["bamboohr:263"]["country"] == "US"
    assert by_id["bamboohr:264"]["workType"] == "Hybrid"
    assert by_id["bamboohr:264"]["city"] == "London"
    assert by_id["bamboohr:264"]["country"] == "CA"


def test_bamboohr_provider_repairs_hostname_company_without_site_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps = _FakeDeps({})
    deps.set_registry_entries(
        "bamboohr",
        [
            {
                "name": "gamepoint.bamboohr.com (BambooHR)",
                "studio": "gamepoint.bamboohr.com",
                "adapter": "bamboohr",
                "listing_url": "https://gamepoint.bamboohr.com/careers",
                "enabledByDefault": True,
            }
        ],
    )
    _bind_fake_deps(monkeypatch, deps)
    payload = {
        "meta": {"totalCount": 1},
        "result": [
            {
                "id": "262",
                "jobOpeningName": "Senior Unity Technical Artist",
                "employmentStatusLabel": "Full-Time",
                "location": {"city": "Krakow", "state": None},
                "atsLocation": {"country": "Poland", "state": None, "province": None, "city": None},
                "isRemote": None,
                "locationType": "0",
            }
        ],
    }

    def fake_urlopen(request: Any, timeout: int) -> _BytesResponse:
        assert request.full_url == "https://gamepoint.bamboohr.com/careers/list"
        return _BytesResponse(json.dumps(payload).encode("utf-8"))

    def fake_fetch(url: str, _timeout: int) -> str:
        assert url == "https://gamepoint.bamboohr.com/careers"
        return "<html><body><main id='root'></main></body></html>"

    monkeypatch.setattr(provider_structured_listing_runner, "urlopen", fake_urlopen)

    rows = provider_api.run_bamboohr_sources_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert len(rows) == 1
    assert rows[0]["company"] == "Gamepoint"
    assert rows[0]["city"] == "Krakow"
    assert rows[0]["country"] == "PL"
    assert rows[0]["workType"] == "Onsite"


def test_bamboohr_provider_rejects_marketing_homepage_as_board(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps = _FakeDeps({})
    deps.set_registry_entries(
        "bamboohr",
        [
            {
                "name": "rockbitegames.bamboohr.com (BambooHR)",
                "studio": "rockbitegames.bamboohr.com",
                "adapter": "bamboohr",
                "listing_url": "https://rockbitegames.bamboohr.com/careers",
                "enabledByDefault": True,
            }
        ],
    )
    _bind_fake_deps(monkeypatch, deps)
    marketing_html = (
        "<!doctype html><html><head><title>BambooHR</title>"
        "<meta property='og:site_name' content='BambooHR'></head><body>"
        "<a href='https://rockbitegames.bamboohr.com/platform/recruiting-software'>Platform</a>"
        "<a href='https://rockbitegames.bamboohr.com/pricing'>Pricing</a>"
        "</body></html>"
    )

    def fake_urlopen(request: Any, timeout: int) -> _BytesResponse:
        assert request.full_url == "https://rockbitegames.bamboohr.com/careers/list"
        return _BytesResponse(marketing_html.encode("utf-8"))

    def fake_fetch(url: str, _timeout: int) -> str:
        assert url == "https://rockbitegames.bamboohr.com/careers"
        return marketing_html

    monkeypatch.setattr(provider_structured_listing_runner, "urlopen", fake_urlopen)

    rows = provider_api.run_bamboohr_sources_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )
    assert rows == []
    diagnostics = deps.SOURCE_DIAGNOSTICS["bamboohr_sources"]
    details = diagnostics["details"][0]
    assert details["status"] == "error"
    assert details["keptCount"] == 0
    assert diagnostics["partialFailure"]["summary"] == "1/1 boards failed"


def test_bamboohr_family_keeps_each_board_when_one_board_401s(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    deps = _FakeDeps({})
    deps.set_registry_entries(
        "bamboohr",
        [
            {
                "id": "bamboohr:api_url:https://good.bamboohr.com/careers/list",
                "name": "good.bamboohr.com (bamboohr)",
                "studio": "good.bamboohr.com",
                "adapter": "bamboohr",
                "listing_url": "https://good.bamboohr.com/careers",
            },
            {
                "id": "bamboohr:api_url:https://mrsw.bamboohr.com/careers/list",
                "name": "mrsw.bamboohr.com (bamboohr)",
                "studio": "mrsw.bamboohr.com",
                "adapter": "bamboohr",
                "listing_url": "https://mrsw.bamboohr.com/careers",
            },
        ],
    )
    _bind_fake_deps(monkeypatch, deps)

    def fake_urlopen(request: Any, timeout: int) -> _BytesResponse:
        assert request.full_url == "https://good.bamboohr.com/careers/list"
        return _BytesResponse(b'{"result": []}')

    def fake_fetch(url: str, _timeout: int) -> str:
        if "mrsw.bamboohr.com" in url:
            raise HttpStatusError(401, url)
        return "<html><body><main id='root'></main></body></html>"

    monkeypatch.setattr(provider_structured_listing_runner, "urlopen", fake_urlopen)

    rows = provider_api.run_bamboohr_sources_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert rows == []
    diagnostics = deps.SOURCE_DIAGNOSTICS["bamboohr_sources"]
    details = {detail["name"]: detail for detail in diagnostics["details"]}
    assert len(details) == 2
    assert details["good.bamboohr.com (bamboohr)"]["status"] == "ok"
    assert details["mrsw.bamboohr.com (bamboohr)"]["status"] == "error"
    assert "HTTP 401" in details["mrsw.bamboohr.com (bamboohr)"]["error"]
    assert len(diagnostics["partialErrors"]) == 1
    assert diagnostics["familyStatus"] == "partial"
    assert diagnostics["partialFailure"]["summary"] == "1/2 boards failed"
