"""The endpoint a stored provider row needs before its adapter can answer.

A registry row may carry only its identity fields (a Greenhouse slug, a Lever
account, a Recruitee subdomain) because the fetch adapters build the URL from
them. The probe used to read only the URL fields, so the same row failed as
"missing adapter or URL" on every re-probe. This leaf reconstructs the endpoint
from the row's own identity, using the same templates the fetch adapters use, so
the write shape and the probe agree.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from src.jobs.common.greenhouse_identity import greenhouse_row_api_url
from src.source_registry_identity import provider_fields_from_row_identity

_URL_FIELDS = ("api_url", "feed_url", "board_url", "listing_url")


def with_probe_endpoint(row: Mapping[str, Any]) -> dict[str, Any]:
    """Return a copy of ``row`` with its adapter endpoint filled when missing."""
    candidate = dict(row)
    for key, value in provider_fields_from_row_identity(candidate).items():
        candidate.setdefault(key, value)
    if any(str(candidate.get(key) or "").strip() for key in _URL_FIELDS):
        return candidate
    adapter = str(candidate.get("adapter") or "").strip().lower()
    url = ""
    if adapter == "greenhouse" and str(candidate.get("slug") or "").strip():
        url = greenhouse_row_api_url(candidate.get("slug"), candidate)
    elif adapter == "lever" and str(candidate.get("account") or "").strip():
        url = f"https://api.lever.co/v0/postings/{candidate['account']}?mode=json"
    elif adapter == "workable" and str(candidate.get("account") or "").strip():
        url = (
            f"https://apply.workable.com/api/v1/widget/accounts/{candidate['account']}?details=true"
        )
    elif adapter == "smartrecruiters" and str(candidate.get("company_id") or "").strip():
        url = f"https://api.smartrecruiters.com/v1/companies/{candidate['company_id']}/postings"
    elif adapter in {"recruitee", "pinpoint"} and str(candidate.get("subdomain") or "").strip():
        subdomain = str(candidate["subdomain"]).strip()
        suffix = "recruitee.com" if adapter == "recruitee" else "pinpointhq.com"
        host = subdomain if "." in subdomain else f"{subdomain}.{suffix}"
        path = "api/offers/" if adapter == "recruitee" else "postings.json"
        url = f"https://{host}/{path}"
    if url:
        candidate["api_url"] = url
    return candidate


__all__ = ["with_probe_endpoint"]
