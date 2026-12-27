"""Diagnostics helpers shared across jobs adapters."""

from __future__ import annotations

from typing import Any

from src.jobs.common.config import SOURCE_DIAGNOSTICS
from src.jobs.text_utils import clean_text


def set_source_diagnostics(
    source_name: str,
    *,
    adapter: str,
    studio: str,
    provider_url: str = "",
    details: list[dict[str, Any]] | None = None,
    partial_errors: list[str] | None = None,
    partial_failure: dict[str, Any] | None = None,
    family_status: str = "",
    pagination: dict[str, Any] | None = None,
) -> None:
    payload: dict[str, Any] = {
        "adapter": clean_text(adapter) or "unknown",
        "studio": clean_text(studio) or "multiple",
        "providerUrl": clean_text(provider_url),
        "details": details or [],
        "partialErrors": partial_errors or [],
    }
    if partial_failure:
        payload["partialFailure"] = partial_failure
    if clean_text(family_status):
        payload["familyStatus"] = clean_text(family_status)
    if pagination:
        payload["pagination"] = dict(pagination)
    SOURCE_DIAGNOSTICS[source_name] = payload


__all__ = ["SOURCE_DIAGNOSTICS", "set_source_diagnostics"]
