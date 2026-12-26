"""Tests for jobs fetcher pipeline provider-family behavior."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest import mock

from src import jobs_fetcher as jf
from src.jobs.adapters import provider_api
from src.jobs.adapters import provider_structured_listing as structured_runner
from src.jobs.common.http import HttpStatusError
from tests.helpers.concurrency import BlockingActiveCounter
from tests.helpers.temp_paths import workspace_tmpdir


class _BambooResponse:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def __enter__(self) -> _BambooResponse:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def read(self) -> bytes:
        return self._payload


def test_provider_family_json_sources_refresh_only_stale_boards() -> None:
    from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module

    calls: list[str] = []
    captured: dict[str, Any] = {}

    def _registry_entries(adapter: str):
        assert adapter == "greenhouse"
        return [
            {
                "name": "Fresh Board",
                "studio": "Fresh Board",
                "endpoint": "https://example.com/fresh.json",
            },
            {
                "name": "Stale Board",
                "studio": "Stale Board",
                "endpoint": "https://example.com/stale.json",
            },
        ]

    def _fetch_with_retries(
        url: str, fetch_text, timeout_s: int, retries: int, backoff_s: float, **_kwargs
    ) -> str:
        calls.append(url)
        return json.dumps({"jobs": [{"id": url}]})

    def _set_source_diagnostics(source_name: str, **kwargs) -> None:
        captured["source_name"] = source_name
        captured["kwargs"] = kwargs

    now = jf.datetime.now(jf.timezone.utc)
    state_rows = {
        "Fresh Board": {
            "lastAdapter": "greenhouse",
            "lastStatus": "ok",
            "lastSuccessAt": (now - jf.timedelta(minutes=5)).isoformat(),
            "lastKeptCount": 2,
            "nextEligibleCheckAt": (now + jf.timedelta(minutes=10)).isoformat(),
            "cacheDecision": "skip_fresh",
            "cacheDecisionReason": "within_freshness_window",
        },
        "Stale Board": {
            "lastAdapter": "greenhouse",
            "lastStatus": "ok",
            "lastSuccessAt": (now - jf.timedelta(hours=3)).isoformat(),
            "lastChangedAt": (now - jf.timedelta(days=2)).isoformat(),
            "lastKeptCount": 2,
        },
    }

    with (
        mock.patch.object(json_feed_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(json_feed_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            json_feed_module,
            "set_source_diagnostics",
            side_effect=_set_source_diagnostics,
        ),
    ):
        rows = json_feed_module._run_json_feed_sources(
            adapter_name="greenhouse",
            registry_adapter="greenhouse",
            default_error="missing endpoint",
            parse_payload=lambda source, payload, studio: [
                {
                    "title": f"{studio} Engineer",
                    "company": studio,
                    "city": "",
                    "country": "Unknown",
                    "workType": "",
                    "contractType": "",
                    "jobLink": f"https://example.com/{str(source.get('name') or '').lower().replace(' ', '-')}",
                    "sector": "Game",
                    "postedAt": "",
                    "sourceJobId": f"greenhouse:{str(source.get('name') or '')}",
                }
            ],
            build_url=lambda source: str(source.get("endpoint") or ""),
            payload_count=lambda payload, parsed: len(parsed),
            fetch_text=lambda url, timeout: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
            source_state_rows=state_rows,
            force_refresh_all=False,
        )
    assert calls == ["https://example.com/stale.json"]
    assert len(rows) == 1
    details = captured["kwargs"]["details"]
    fresh_detail = next(row for row in details if row["name"] == "Fresh Board")
    stale_detail = next(row for row in details if row["name"] == "Stale Board")
    assert fresh_detail["status"] == "excluded"
    assert fresh_detail["cacheDecision"] == "skip_fresh"
    assert int(fresh_detail["durationMs"]) >= 0
    assert stale_detail["status"] == "ok"
    assert stale_detail["cacheDecision"] == "run_now"
    assert stale_detail["providerUrl"] == "https://example.com/stale.json"
    assert int(stale_detail["durationMs"]) >= 0
    assert int(stale_detail["fetchMs"]) >= 0
    assert int(stale_detail["parseMs"]) >= 0


def test_bamboohr_family_report_keeps_board_rows_when_one_board_401s(
    monkeypatch: Any,
) -> None:
    boards = [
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
    ]

    def fake_urlopen(request: Any, timeout: int) -> _BambooResponse:
        assert request.full_url == "https://good.bamboohr.com/careers/list"
        return _BambooResponse(b'{"result": []}')

    def fake_fetch(url: str, _timeout: int) -> str:
        if "mrsw.bamboohr.com" in url:
            raise HttpStatusError(401, url)
        return "<html><body><main id='root'></main></body></html>"

    def loader(**kwargs: Any) -> list[Any]:
        return provider_api.run_bamboohr_sources_source(
            fetch_text=fake_fetch,
            timeout_s=int(kwargs.get("timeout_s") or 5),
            retries=int(kwargs.get("retries") or 0),
            backoff_s=float(kwargs.get("backoff_s") or 0.0),
            source_state_rows=kwargs.get("source_state_rows"),
            force_refresh_all=True,
        )

    monkeypatch.setattr(structured_runner, "registry_entries", lambda _adapter: boards)
    monkeypatch.setattr(structured_runner, "urlopen", fake_urlopen)
    with workspace_tmpdir("jobs-fetcher-bamboohr-family") as tmp:
        report = jf.run_pipeline(
            output_dir=Path(tmp),
            source_loaders=[("bamboohr_sources", loader)],
            show_progress=False,
            force_refresh_all=True,
        )

    row = next(item for item in report["sources"] if item["name"] == "bamboohr_sources")
    assert row["status"] == "error"
    assert len(row["details"]) == 2
    assert row["partialFailure"]["summary"] == "1/2 boards failed"
    boards_by_name = {item["name"]: item for item in report["boardResults"]}
    assert set(boards_by_name) == {
        "good.bamboohr.com (bamboohr)",
        "mrsw.bamboohr.com (bamboohr)",
    }
    assert boards_by_name["good.bamboohr.com (bamboohr)"]["status"] == "ok"
    assert boards_by_name["mrsw.bamboohr.com (bamboohr)"]["status"] == "error"
    assert "HTTP 401" in boards_by_name["mrsw.bamboohr.com (bamboohr)"]["error"]


def test_provider_family_revalidate_only_board_skips_fetch_on_not_modified() -> None:
    from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module

    calls: list[str] = []
    captured: dict[str, Any] = {}

    def _registry_entries(adapter: str):
        assert adapter == "lever"
        return [
            {
                "name": "Revalidate Board",
                "studio": "Revalidate Board",
                "endpoint": "https://example.com/revalidate.json",
            }
        ]

    def _fetch_with_retries(
        url: str, fetch_text, timeout_s: int, retries: int, backoff_s: float, **_kwargs
    ) -> str:
        calls.append(url)
        return "[]"

    def _set_source_diagnostics(source_name: str, **kwargs) -> None:
        captured["kwargs"] = kwargs

    now = jf.datetime.now(jf.timezone.utc)
    state_rows = {
        "Revalidate Board": {
            "lastAdapter": "lever",
            "lastStatus": "ok",
            "lastSuccessAt": (now - jf.timedelta(minutes=30)).isoformat(),
            "lastChangedAt": (now - jf.timedelta(days=2)).isoformat(),
            "lastKeptCount": 1,
            "lastHttpEtag": "etag-1",
            "lastFetchUrl": "https://example.com/revalidate.json",
        }
    }

    with (
        mock.patch.object(json_feed_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(json_feed_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            json_feed_module,
            "set_source_diagnostics",
            side_effect=_set_source_diagnostics,
        ),
        mock.patch.object(
            json_feed_module,
            "conditional_revalidate_url",
            return_value={
                "supported": True,
                "notModified": True,
                "statusCode": 304,
                "etag": "etag-1",
                "lastModified": "",
            },
        ),
    ):
        rows = json_feed_module._run_json_feed_sources(
            adapter_name="lever",
            registry_adapter="lever",
            default_error="missing endpoint",
            parse_payload=lambda source, payload, studio: [],
            build_url=lambda source: str(source.get("endpoint") or ""),
            payload_count=lambda payload, parsed: len(parsed),
            fetch_text=lambda url, timeout: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
            source_state_rows=state_rows,
            force_refresh_all=False,
        )
    assert rows == []
    assert calls == []
    details = captured["kwargs"]["details"]
    assert len(details) == 1
    assert details[0]["status"] == "excluded"
    assert details[0]["cacheDecision"] == "revalidate_only"
    assert details[0]["cacheDecisionReason"] == "not_modified_304"
    assert details[0]["httpStatus"] == 304


def test_json_feed_family_reports_raw_and_filtered_rows() -> None:
    """The real Lever spec must hand its parser accounting to the family detail row."""
    from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module

    captured: dict[str, Any] = {}

    def _registry_entries(adapter: str):
        assert adapter == "lever"
        return [{"name": "Studio A", "studio": "Studio A", "account": "studio-a"}]

    def _fetch_with_retries(
        url: str, fetch_text, timeout_s: int, retries: int, backoff_s: float, **_kwargs
    ) -> str:
        assert url == "https://api.lever.co/v0/postings/studio-a?mode=json"
        return json.dumps(
            [
                {
                    "id": "1",
                    "text": "Gameplay Engineer",
                    "hostedUrl": "https://jobs.lever.co/studio-a/1",
                    "categories": {"team": "Game Engineering"},
                    "descriptionPlain": "Build gameplay systems for our game team.",
                },
                {
                    "id": "2",
                    "text": "Senior Accountant",
                    "hostedUrl": "https://jobs.lever.co/studio-a/2",
                    "categories": {"team": "Finance"},
                    "descriptionPlain": "Own the ledger.",
                },
                {"id": "3", "text": "Gameplay Engineer"},
            ]
        )

    def _set_source_diagnostics(source_name: str, **kwargs) -> None:
        captured["source_name"] = source_name
        captured["kwargs"] = kwargs

    with (
        mock.patch.object(json_feed_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(json_feed_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            json_feed_module,
            "set_source_diagnostics",
            side_effect=_set_source_diagnostics,
        ),
    ):
        rows = json_feed_module._json_feed_plugin("lever").run(
            fetch_text=lambda url, timeout: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
        )

    assert captured["source_name"] == "lever_sources"
    assert captured["kwargs"]["family_status"] == ""
    assert "partial_failure" not in captured["kwargs"]
    assert [row["title"] for row in rows] == ["Gameplay Engineer"]
    detail = captured["kwargs"]["details"][0]
    assert detail["slug"] == "studio-a"
    assert detail["rawCount"] == 3
    assert detail["fetchedCount"] == 3
    assert detail["keptCount"] == 1
    assert detail["droppedCount"] == 2
    assert detail["dropReasons"] == {"missing_title_or_link": 1, "non_game_job": 1}


def _fully_filtered_family_loader():
    """A provider family whose only board served 25 rows and kept none."""

    def loader(**_: object) -> list[Any]:
        jf.SOURCE_DIAGNOSTICS["greenhouse_boards"] = {
            "adapter": "greenhouse",
            "studio": "multiple",
            "details": [
                {
                    "name": "Penn Interactive",
                    "status": "ok",
                    "cacheDecision": "run_now",
                    "fetchedCount": 25,
                    "rawCount": 25,
                    "keptCount": 0,
                    "droppedCount": 25,
                    "dropReasons": {"non_game_job": 25},
                }
            ],
        }
        return []

    return loader


def test_fully_filtered_family_rolls_its_raw_rows_into_summary_totals() -> None:
    """`summary.rawFetched` must count what the boards served, not what survived parsing.

    The raised family `fetchedCount` is what the crawl summary sums, so the isolated
    Penn Interactive shape (25 rows, 25 filtered) contributes 25 to `rawFetched` and
    25 to `canonicalDropped` instead of participating as 0 fetched / 0 dropped.
    """
    with workspace_tmpdir("jobs-fetcher-family-summary") as tmp:
        report = jf.run_pipeline(
            output_dir=Path(tmp),
            source_loaders=[("greenhouse_boards", _fully_filtered_family_loader())],
            show_progress=False,
            force_refresh_all=True,
        )

    row = next(item for item in report["sources"] if item["name"] == "greenhouse_boards")
    summary = report["summary"]
    assert row["fetchedCount"] == 25
    assert row["keptCount"] == 0
    assert summary["rawFetched"] == 25
    assert summary["canonicalKept"] == 0
    assert summary["canonicalDropped"] == 25


def test_fully_filtered_family_loss_block_stays_loader_derived() -> None:
    """Deliberate: `loss` describes the loader-to-output flow, not the adapter's drops.

    The board's 25 rows all died inside the adapter's own filter, so canonicalisation
    never saw one. Raising `loss.rawFetched`/`canonicalDropped` to 25 would claim
    canonicalisation dropped them and turn `has_all_rows_canonical_dropped` true -- the
    guard that short-circuits the zero-kept diagnosis when canonicalisation dropped
    everything it saw. The block therefore stays 0/0/0 beside `fetchedCount`/`rawCount` 25.
    """
    with workspace_tmpdir("jobs-fetcher-family-loss") as tmp:
        report = jf.run_pipeline(
            output_dir=Path(tmp),
            source_loaders=[("greenhouse_boards", _fully_filtered_family_loader())],
            show_progress=False,
            force_refresh_all=True,
        )

    row = next(item for item in report["sources"] if item["name"] == "greenhouse_boards")
    loss = row["loss"]
    assert row["rawCount"] == 25
    assert loss["rawFetched"] == 0
    assert loss["canonicalDropped"] == 0
    assert loss["canonicalKept"] == 0
    assert report["summary"]["rawFetched"] == 25


def test_json_feed_family_row_fetched_count_is_its_boards_raw_rows() -> None:
    """The Lever family row must report what its boards served, not what survived parsing.

    ``_run_json_feed_sources`` returns only the parser's kept rows, so the family source
    row inherited that as its ``fetchedCount``: a board serving 3 rows and keeping 1 read
    ``fetchedCount: 1`` beside a detail entry saying ``fetchedCount: 3, rawCount: 3``.
    The isolated Penn Interactive greenhouse run showed the same gap at its extreme --
    family ``fetchedCount: 0`` over a detail with 25 fetched and 25 raw.
    """
    from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module

    def _registry_entries(adapter: str):
        assert adapter == "lever"
        return [{"name": "Studio A", "studio": "Studio A", "account": "studio-a"}]

    def _fetch_with_retries(
        url: str, fetch_text, timeout_s: int, retries: int, backoff_s: float, **_kwargs
    ) -> str:
        assert url == "https://api.lever.co/v0/postings/studio-a?mode=json"
        return json.dumps(
            [
                {
                    "id": "1",
                    "text": "Gameplay Engineer",
                    "hostedUrl": "https://jobs.lever.co/studio-a/1",
                    "categories": {
                        "location": "Amsterdam, Netherlands",
                        "team": "Game Engineering",
                    },
                    "descriptionPlain": "Build gameplay systems for our game team.",
                },
                {
                    "id": "2",
                    "text": "Senior Accountant",
                    "hostedUrl": "https://jobs.lever.co/studio-a/2",
                    "categories": {"location": "Amsterdam, Netherlands", "team": "Finance"},
                    "descriptionPlain": "Own the ledger.",
                },
                {
                    "id": "3",
                    "text": "Legal Counsel",
                    "hostedUrl": "https://jobs.lever.co/studio-a/3",
                    "categories": {"location": "Amsterdam, Netherlands", "team": "Legal"},
                    "descriptionPlain": "Advise on contracts.",
                },
            ]
        )

    # Explicit parameters, not ``**kwargs``: the pipeline forwards its callback seams to
    # a var-kwargs loader, and ``_run_json_feed_sources`` accepts neither.
    def _lever_loader(
        fetch_text, timeout_s, retries, backoff_s, source_state_rows=None, force_refresh_all=False
    ):
        return json_feed_module._json_feed_plugin("lever").run(
            fetch_text=fetch_text,
            timeout_s=timeout_s,
            retries=retries,
            backoff_s=backoff_s,
            source_state_rows=source_state_rows,
            force_refresh_all=force_refresh_all,
        )

    with (
        mock.patch.object(json_feed_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(json_feed_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        workspace_tmpdir("jobs-fetcher-json-feed-fetched") as tmp,
    ):
        report = jf.run_pipeline(
            output_dir=Path(tmp),
            source_loaders=[("lever_sources", _lever_loader)],
            show_progress=False,
            force_refresh_all=True,
        )

    row = next(item for item in report["sources"] if item["name"] == "lever_sources")
    assert row["rawCount"] == 3
    assert row["fetchedCount"] == 3
    assert row["keptCount"] == 1
    assert row["droppedCount"] == 2
    assert row["dropReasons"] == {"non_game_job": 2}


def test_teamtailor_sources_skip_fresh_listing_without_fetching() -> None:
    from src.jobs.adapters.plugins.provider_api import teamtailor_runner as teamtailor_module

    calls: list[str] = []
    captured: dict[str, Any] = {}

    def _registry_entries(adapter: str):
        assert adapter == "teamtailor"
        return [
            {
                "name": "Paradox Teamtailor",
                "studio": "Paradox Interactive",
                "listing_url": "https://career.paradoxplaza.com/jobs",
                "base_url": "https://career.paradoxplaza.com",
                "company": "Paradox Interactive",
            }
        ]

    def _fetch_with_retries(
        url: str, fetch_text, timeout_s: int, retries: int, backoff_s: float, **_kwargs
    ) -> str:
        calls.append(url)
        return ""

    def _set_source_diagnostics(source_name: str, **kwargs) -> None:
        captured["kwargs"] = kwargs

    now = jf.datetime.now(jf.timezone.utc)
    state_rows = {
        "Paradox Teamtailor": {
            "lastAdapter": "teamtailor",
            "lastStatus": "ok",
            "lastSuccessAt": (now - jf.timedelta(minutes=5)).isoformat(),
            "lastKeptCount": 3,
            "nextEligibleCheckAt": (now + jf.timedelta(minutes=20)).isoformat(),
            "cacheDecision": "skip_fresh",
            "cacheDecisionReason": "within_freshness_window",
        }
    }

    with (
        mock.patch.object(teamtailor_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(teamtailor_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            teamtailor_module,
            "set_source_diagnostics",
            side_effect=_set_source_diagnostics,
        ),
    ):
        rows = teamtailor_module._run_teamtailor_sources(
            fetch_text=lambda url, timeout: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
            source_state_rows=state_rows,
            force_refresh_all=False,
        )
    assert rows == []
    assert calls == []
    details = captured["kwargs"]["details"]
    assert len(details) == 1
    assert details[0]["status"] == "excluded"
    assert details[0]["cacheDecision"] == "skip_fresh"
    assert details[0]["cacheDecisionReason"] == "within_freshness_window"


def test_teamtailor_sources_fetch_detail_pages_with_bounded_concurrency() -> None:
    from src.jobs.adapters.plugins.provider_api import teamtailor_runner as teamtailor_module

    captured: dict[str, Any] = {}
    max_workers_seen: list[int] = []

    class FakeExecutor:
        def __init__(self, max_workers: int) -> None:
            max_workers_seen.append(max_workers)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def map(self, fn, items):
            return [fn(item) for item in items]

    def _registry_entries(adapter: str):
        assert adapter == "teamtailor"
        return [
            {
                "name": "Concurrent Teamtailor",
                "studio": "Concurrent Studio",
                "listing_url": "https://concurrent.example/jobs",
                "base_url": "https://concurrent.example",
                "company": "Concurrent Studio",
            }
        ]

    def _fetch_with_retries(
        url: str, _fetch_text, _timeout_s: int, _retries: int, _backoff_s: float, **_kwargs
    ) -> str:
        return f"<html>{url}</html>"

    def _parse_listing_links(_html: str, *, base_url: str) -> list[str]:
        assert base_url == "https://concurrent.example"
        return [
            "https://concurrent.example/jobs/one",
            "https://concurrent.example/jobs/two",
            "https://concurrent.example/jobs/three",
        ]

    def _parse_jobpostings_from_html(_html: str, **kwargs):
        return [
            {
                "sourceJobId": kwargs["fallback_source_id_prefix"],
                "title": "Gameplay Engineer",
                "company": kwargs["fallback_company"],
                "city": "",
                "country": "Unknown",
                "workType": "",
                "contractType": "",
                "jobLink": kwargs["base_url"],
                "sector": "Game",
                "postedAt": "",
            }
        ]

    def _set_source_diagnostics(_source_name: str, **kwargs) -> None:
        captured["details"] = kwargs["details"]

    with (
        mock.patch.object(teamtailor_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(teamtailor_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            teamtailor_module,
            "parse_teamtailor_listing_links",
            side_effect=_parse_listing_links,
        ),
        mock.patch.object(
            teamtailor_module,
            "parse_jobpostings_from_html",
            side_effect=_parse_jobpostings_from_html,
        ),
        mock.patch.object(teamtailor_module, "ThreadPoolExecutor", FakeExecutor),
        mock.patch.object(
            teamtailor_module,
            "set_source_diagnostics",
            side_effect=_set_source_diagnostics,
        ),
    ):
        rows = teamtailor_module._run_teamtailor_sources(
            fetch_text=lambda _url, _timeout: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
        )

    assert len(rows) == 3
    assert max_workers_seen == [3]
    assert captured["details"][0]["detailFetchConcurrency"] == 6


def test_teamtailor_sources_fetch_sources_with_bounded_concurrency() -> None:
    from src.jobs.adapters.plugins.provider_api import teamtailor_runner as teamtailor_module

    fetches = BlockingActiveCounter(auto_release_at=2)
    captured: dict[str, Any] = {}

    def _registry_entries(adapter: str) -> list[dict[str, object]]:
        assert adapter == "teamtailor"
        return [
            {
                "name": f"Concurrent Teamtailor {idx}",
                "studio": f"Concurrent Studio {idx}",
                "listing_url": f"https://concurrent-{idx}.teamtailor.com/jobs",
                "base_url": f"https://concurrent-{idx}.teamtailor.com",
            }
            for idx in range(1, 4)
        ]

    def _fetch_with_retries(
        url: str,
        fetch_text: object,
        timeout_s: int,
        retries: int,
        backoff_s: float,
        **_kwargs,
    ) -> str:
        _ = fetch_text, timeout_s, retries, backoff_s
        fetches.enter()
        try:
            fetches.wait_released()
            return "<html>listing</html>" if url.endswith("/jobs") else "<html>detail</html>"
        finally:
            fetches.exit()

    def _parse_listing_links(listing_html: str, *, base_url: str) -> list[str]:
        _ = listing_html
        return [f"{base_url}/jobs/1"]

    def _parse_jobpostings_from_html(
        html: str,
        *,
        base_url: str,
        fallback_company: str,
        fallback_source_id_prefix: str,
    ) -> list[dict[str, object]]:
        _ = html, fallback_source_id_prefix
        return [
            {
                "sourceJobId": f"{base_url}:1",
                "title": "Engineer",
                "company": fallback_company or "Unknown",
                "city": "",
                "country": "Unknown",
                "workType": "",
                "contractType": "",
                "jobLink": base_url,
                "sector": "Game",
                "postedAt": "",
            }
        ]

    def _set_source_diagnostics(
        name: str,
        *,
        adapter: str,
        studio: str,
        provider_url: str = "",
        details: list[dict[str, object]],
        partial_errors: list[str],
    ) -> None:
        captured.update(
            {
                "name": name,
                "adapter": adapter,
                "studio": studio,
                "providerUrl": provider_url,
                "details": details,
                "partialErrors": partial_errors,
            }
        )

    with (
        mock.patch.object(teamtailor_module, "registry_entries", side_effect=_registry_entries),
        mock.patch.object(teamtailor_module, "fetch_with_retries", side_effect=_fetch_with_retries),
        mock.patch.object(
            teamtailor_module,
            "parse_teamtailor_listing_links",
            side_effect=_parse_listing_links,
        ),
        mock.patch.object(
            teamtailor_module,
            "parse_jobpostings_from_html",
            side_effect=_parse_jobpostings_from_html,
        ),
        mock.patch.object(
            teamtailor_module, "set_source_diagnostics", side_effect=_set_source_diagnostics
        ),
    ):
        rows = teamtailor_module._run_teamtailor_sources(
            fetch_text=lambda _url, _timeout: "",
            timeout_s=5,
            retries=1,
            backoff_s=0,
        )

    assert fetches.peak > 1
    assert [row["studio"] for row in rows] == [
        "Concurrent Studio 1",
        "Concurrent Studio 2",
        "Concurrent Studio 3",
    ]
    assert [detail["sourceFetchConcurrency"] for detail in captured["details"]] == [3, 3, 3]
    assert [detail["keptCount"] for detail in captured["details"]] == [1, 1, 1]
