"""Provider dispatch wiring for per-board progress and bounds."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters import provider_api
from src.jobs.adapters.plugins.provider_api import json_feed
from src.jobs.common import config as common_config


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
