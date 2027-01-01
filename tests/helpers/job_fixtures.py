from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tests.helpers.inline_root_builders import make_helpers_job_fixtures_52

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures"


def _fixture(name: str) -> str:
    return (FIXTURES_DIR / name).read_text(encoding="utf-8")


def _fixture_json(name: str):
    return json.loads(_fixture(name))


def storage_reclaim_row(index: int) -> dict[str, object]:
    return {
        "id": index,
        "title": f"Job {index}",
        "company": "Studio",
        "city": "Amsterdam",
        "country": "Netherlands",
        "jobLink": f"https://example.test/jobs/{index}",
        "source": "Example",
        "sourceJobId": f"job-{index}",
        "status": "active",
        "firstSeenAt": "2026-11-15T10:00:00Z",
        "lastSeenAt": "2026-11-15T10:00:00Z",
        "sourceBundle": [],
    }


def data_quality_row(**overrides: Any) -> dict[str, Any]:
    row: dict[str, Any] = _fixture_json("inline/bridge/test_data_quality_43.json")
    row.update(overrides)
    return row


def clean_data_quality_rows(count: int) -> list[dict[str, Any]]:
    return [
        data_quality_row(
            title=f"Gameplay Engineer {index}",
            company=f"Studio {index}",
            jobLink=f"https://example.test/jobs/{index}",
        )
        for index in range(count)
    ]


class SourceDiagnosticsMixin:
    """Record per-source diagnostics on a fake adapter deps object."""

    SOURCE_DIAGNOSTICS: dict[str, dict[str, Any]]

    def set_source_diagnostics(
        self,
        name: str,
        *,
        adapter: str,
        studio: str,
        provider_url: str = "",
        details: list[dict[str, Any]],
        partial_errors: list[str],
        partial_failure: dict[str, Any] | None = None,
        family_status: str = "",
    ) -> None:
        payload: dict[str, Any] = make_helpers_job_fixtures_52(
            adapter, studio, provider_url, details, partial_errors
        )
        if partial_failure:
            payload["partialFailure"] = partial_failure
        if family_status:
            payload["familyStatus"] = family_status
        self.SOURCE_DIAGNOSTICS[name] = payload
