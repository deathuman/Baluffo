"""Provider dispatch wiring for per-board progress and bounds."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters.plugins.provider_api import html_board, json_feed
from src.jobs.common import config as common_config
from tests.helpers.job_fixtures import _fixture


def test_workable_dispatch_forwards_board_progress_and_timing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        json_feed,
        "registry_entries",
        lambda _adapter: [
            {
                "id": "workable:demo",
                "name": "demo (Workable)",
                "studio": "Demo Studio",
                "api_url": "https://apply.workable.com/api/v1/widget/accounts/demo?details=true",
            }
        ],
    )
    called: list[dict[str, Any]] = []
    common_config.SOURCE_DIAGNOSTICS.pop("workable_sources", None)
    rows = provider_api._dispatch_provider_api(
        "workable_sources",
        fetch_text=lambda _url, _timeout: '{"jobs": []}',
        timeout_s=1,
        retries=0,
        backoff_s=0.0,
        progress_callback=lambda **kwargs: called.append(kwargs),
        board_timeout_s=0.5,
    )

    assert rows == []
    assert len(called) == 2
    assert all(call["phase_key"] == "provider_board" for call in called)
    assert called[0]["target_label"] == "demo (Workable) (1/1)"
    assert called[-1]["counts"]["completed"] == 1
    assert called[-1]["counts"]["total"] == 1
    detail = common_config.SOURCE_DIAGNOSTICS["workable_sources"]["details"][0]
    assert detail["status"] == "ok"
    assert detail["outcome"] == "ok"
    assert detail["startedAt"] and detail["finishedAt"]
    assert detail["boardTimeoutMs"] == 500


def test_breezy_dispatch_accepts_pipeline_progress_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        html_board,
        "registry_entries",
        lambda _adapter: [
            {
                "name": "YallaPlay (Breezy)",
                "studio": "YallaPlay",
                "board_url": "https://yallaplay.breezy.hr/",
            }
        ],
    )

    def fake_fetch_with_retries(
        _url: str,
        _fetch_text: Any,
        _timeout_s: int,
        _retries: int,
        _backoff_s: float,
        capture_headers: dict[str, str] | None = None,
    ) -> str:
        if capture_headers is not None:
            capture_headers["status"] = "200"
        return _fixture("breezy_jobs.html")

    monkeypatch.setattr(html_board, "fetch_with_retries", fake_fetch_with_retries)
    progress: list[dict[str, Any]] = []
    common_config.SOURCE_DIAGNOSTICS.pop("breezy_sources", None)

    rows = provider_api.run_breezy_sources_source(
        fetch_text=lambda _url, _timeout: "",
        timeout_s=5,
        retries=1,
        backoff_s=0.0,
        progress_callback=lambda **kwargs: progress.append(kwargs),
    )

    assert len(rows) == 2
    assert len(progress) == 2
    assert all(call["phase_key"] == "provider_board" for call in progress)
    assert progress[0]["target_label"] == "YallaPlay (Breezy) (1/1)"
    assert progress[-1]["target_label"] == "YallaPlay (Breezy): ok (1/1)"
    assert progress[-1]["counts"] == {
        "total": 1,
        "completed": 1,
        "failed": 0,
        "timedOut": 0,
        "outcome": "ok",
    }
