"""Provider per-board entry reports carry the registry source id."""

from __future__ import annotations

from typing import Any

from src.jobs.adapters.plugins.provider_api.json_feed import _entry_extra_for_board
from src.jobs.adapters.plugins.provider_api.lifecycle import run_registry_entries_source
from src.jobs.adapters.provider_structured_listing import _structured_entry_report
from src.shared.fetch_report_normalization import normalize_bridge_fetch_report_source_row


def test_run_registry_entries_source_stamps_source_id_when_entry_omits_it() -> None:
    captured: dict[str, Any] = {}

    def run_entry(
        source: dict[str, Any], **_kwargs: Any
    ) -> tuple[list[Any], dict[str, object], None]:
        return [], {"name": source["name"], "status": "ok"}, None

    def set_diagnostics(_name: str, **kwargs: Any) -> None:
        captured.update(kwargs)

    run_registry_entries_source(
        registry_entries_fn=lambda _key: [
            {"id": "greenhouse:slug:acme", "name": "Acme (Greenhouse)"}
        ],
        registry_key="greenhouse",
        source_name="greenhouse_boards",
        adapter_name="greenhouse",
        run_entry=run_entry,
        set_diagnostics=set_diagnostics,
        fetch_text=lambda _url, _timeout: "",
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
    )
    assert captured["details"][0]["sourceId"] == "greenhouse:slug:acme"


def test_run_registry_entries_source_keeps_an_explicit_source_id() -> None:
    captured: dict[str, Any] = {}

    def run_entry(
        source: dict[str, Any], **_kwargs: Any
    ) -> tuple[list[Any], dict[str, object], None]:
        return [], {"name": source["name"], "sourceId": "explicit", "status": "ok"}, None

    run_registry_entries_source(
        registry_entries_fn=lambda _key: [
            {"id": "greenhouse:slug:acme", "name": "Acme (Greenhouse)"}
        ],
        registry_key="greenhouse",
        source_name="greenhouse_boards",
        adapter_name="greenhouse",
        run_entry=run_entry,
        set_diagnostics=lambda _name, **kwargs: captured.update(kwargs),
        fetch_text=lambda _url, _timeout: "",
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
    )
    assert captured["details"][0]["sourceId"] == "explicit"


def test_provider_helpers_include_source_id() -> None:
    extra = _entry_extra_for_board(
        endpoint="https://api.example.org/jobs",
        board_slug="acme",
        source_id="ashby:board_url:https://jobs.ashbyhq.com/acme",
    )
    assert extra["sourceId"] == "ashby:board_url:https://jobs.ashbyhq.com/acme"
    report = _structured_entry_report(
        adapter_name="bamboohr",
        studio="Acme",
        source_name="Acme (BambooHR)",
        source_id="bamboohr:acme",
    )
    assert report["sourceId"] == "bamboohr:acme"


def test_bridge_normalization_keeps_detail_source_id() -> None:
    normalized = normalize_bridge_fetch_report_source_row(
        {
            "name": "greenhouse_boards",
            "adapter": "greenhouse",
            "status": "ok",
            "details": [
                {
                    "name": "Acme (Greenhouse)",
                    "sourceId": "greenhouse:slug:acme",
                    "status": "ok",
                    "fetchedCount": 1,
                    "keptCount": 1,
                }
            ],
        }
    )
    assert normalized is not None
    assert normalized["details"][0]["sourceId"] == "greenhouse:slug:acme"
