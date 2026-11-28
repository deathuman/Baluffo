"""Minimal API object for the fetch-report routes.

Shared by the route tests so one double covers the narrow surface those routes
need; keep it to the members the routes actually read.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any


class MinimalFetchReportRouteApi:
    def __init__(self, root: Path) -> None:
        self.runtime_config = SimpleNamespace(data_dir=root)
        self.FETCHER_LOG_PATH = root / "fetcher.log"
        self.JOBS_FETCH_REPORT_PATH = root / "jobs-fetch-report.json"
        self.DEDUP_REVIEW_STATE_PATH = root / "dedup-review-state.json"
        self.live_task_payload: dict[str, Any] = {}

    def get_task_live_payload(self, task_type: str, *, summary: bool = False) -> dict[str, Any]:
        return self.live_task_payload if task_type == "fetch" else {}

    def normalize_fetch_report_contract(self, payload: Any) -> dict[str, Any]:
        return dict(payload) if isinstance(payload, dict) else {}
