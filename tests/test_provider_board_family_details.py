"""Workable family ceiling keeps every per-board diagnostics row."""

from __future__ import annotations

import time
from typing import Any

import pytest

from src.jobs.adapters.plugins.provider_api import json_feed
from src.jobs.common import config as common_config


def _workable_entries() -> list[dict[str, object]]:
    return [
        {
            "id": "workable:slow",
            "name": "slow-board (Workable)",
            "studio": "Slow Studio",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/slow?details=true",
        },
        {
            "id": "workable:fast-a",
            "name": "fast-a (Workable)",
            "studio": "Fast A",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/fast-a?details=true",
        },
        {
            "id": "workable:fast-b",
            "name": "fast-b (Workable)",
            "studio": "Fast B",
            "api_url": "https://apply.workable.com/api/v1/widget/accounts/fast-b?details=true",
        },
    ]


def test_slow_progress_writes_cannot_abandon_family_ceiling_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.jobs.pipeline_source_loop import _run_with_source_ceiling

    monkeypatch.setattr(json_feed, "registry_entries", lambda _adapter: _workable_entries())
    monkeypatch.setattr(common_config, "fetch_source_ceiling_s", lambda: 0.4)

    def fake_fetch(_url: str, _timeout: int) -> str:
        time.sleep(0.6)
        return "{}"

    def parse(_source: dict[str, object], _payload: Any, _studio: str):
        return ([], {})

    def slow_progress(**_kwargs: Any) -> None:
        # One task-state write per board callback; live writes exceeded the 1 s reserve.
        time.sleep(0.01)

    progress: list[dict[str, Any]] = []

    def progress_callback(**kwargs: Any) -> None:
        progress.append(kwargs)
        slow_progress(**kwargs)

    common_config.SOURCE_DIAGNOSTICS.pop("workable_sources", None)

    def run_family() -> tuple[dict[str, Any], list[Any]]:
        rows = json_feed._run_json_feed_sources(
            adapter_name="workable",
            registry_adapter="workable",
            default_error="missing board_url",
            build_url=lambda source: str(source["api_url"]),
            fetch_text=fake_fetch,
            parse_payload_with_stats=parse,
            timeout_s=1,
            retries=0,
            backoff_s=0.0,
            source_fetch_concurrency=1,
            board_timeout_s=10.0,
            progress_callback=progress_callback,
        )
        return {"rows": rows}, rows

    payload, rows = _run_with_source_ceiling(
        run_family, source_name="workable_sources", ceiling_s=0.4
    )
    assert rows == []
    assert payload == {"rows": []}
    labels = [str(call.get("target_label") or "") for call in progress]
    assert labels, "the first board still reports progress"
    assert not any("fast-a" in label or "fast-b" in label for label in labels)
    diagnostics = common_config.SOURCE_DIAGNOSTICS["workable_sources"]
    details = diagnostics["details"]
    assert len(details) == 3
    assert [detail["name"] for detail in details] == [
        "slow-board (Workable)",
        "fast-a (Workable)",
        "fast-b (Workable)",
    ]
    assert all(detail["status"] == "error" for detail in details)
    assert all(detail["timedOut"] is True for detail in details)
    assert all(detail["deadlineKind"] == "family_ceiling" for detail in details)
    assert diagnostics["familyStatus"] == "failed"
