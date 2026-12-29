from __future__ import annotations

import json
from pathlib import Path
from typing import Any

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
        payload: dict[str, Any] = {
            "adapter": adapter,
            "studio": studio,
            "providerUrl": provider_url,
            "details": details,
            "partialErrors": partial_errors,
        }
        if partial_failure:
            payload["partialFailure"] = partial_failure
        if family_status:
            payload["familyStatus"] = family_status
        self.SOURCE_DIAGNOSTICS[name] = payload
