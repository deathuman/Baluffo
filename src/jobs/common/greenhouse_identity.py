from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.common.config import GREENHOUSE_JOBS_URL_TEMPLATE
from src.jobs.text_utils import normalize_url

# Board host -> the API region that serves it. Every set, pattern row and endpoint
# below derives from this table, so a new host is one line here and nothing else.
GREENHOUSE_BOARD_HOST_REGIONS = {
    "boards.greenhouse.io": "us",
    "job-boards.greenhouse.io": "us",
    "boards.eu.greenhouse.io": "eu",
    "job-boards.eu.greenhouse.io": "eu",
}
# Not board pages, but a pasted URL on one still names the board in its path.
GREENHOUSE_ENDPOINT_HOSTS = ("jobs.greenhouse.io", "boards-api.greenhouse.io")

GREENHOUSE_BOARD_HOSTS = frozenset(GREENHOUSE_BOARD_HOST_REGIONS)
_GREENHOUSE_US_HOSTS = frozenset(
    host for host, region in GREENHOUSE_BOARD_HOST_REGIONS.items() if region == "us"
)
GREENHOUSE_JOBS_URL_TEMPLATE_EU = (
    "https://boards-api.eu.greenhouse.io/v1/boards/{slug}/jobs?content=true"
)
_GREENHOUSE_JOBS_URL_TEMPLATES = {
    "us": GREENHOUSE_JOBS_URL_TEMPLATE,
    "eu": GREENHOUSE_JOBS_URL_TEMPLATE_EU,
}


def _host_text(host: Any) -> str:
    return str(host or "").strip().lower().rstrip(".")


def _region_for(host: Any) -> str:
    return GREENHOUSE_BOARD_HOST_REGIONS.get(_host_text(host), "us")


def _api_url(slug: Any, region: str) -> str:
    return _GREENHOUSE_JOBS_URL_TEMPLATES[region].format(slug=slug)


def greenhouse_board_api_url(slug: Any, host: Any = "") -> str:
    """The board JSON endpoint for ``slug`` on the API host that serves ``host``.

    A host the table does not know falls back to the US endpoint, which is what a
    caller without a board URL means.
    """
    return _api_url(slug, _region_for(host))


def greenhouse_row_api_url(slug: Any, row: Mapping[str, Any]) -> str:
    """The endpoint for a registry row, from the board URL it carries.

    Any non-US board URL wins over a US ``api_url``: a row written before the EU
    fix carries the US endpoint but the EU board URL it was added from.
    """
    regions = [
        _region_for(urlparse(str(row.get(key) or "")).netloc)
        for key in ("api_url", "careersUrl", "listing_url")
    ]
    return _api_url(slug, next((region for region in regions if region != "us"), "us"))


def greenhouse_job_identity_from_url(url: Any, *, include_all_regions: bool = False) -> str:
    normalized = normalize_url(url)
    if not normalized:
        return ""
    parsed = urlparse(normalized)
    hosts = GREENHOUSE_BOARD_HOSTS if include_all_regions else _GREENHOUSE_US_HOSTS
    if parsed.netloc.lower() not in hosts:
        return ""
    match = re.match(r"^/([^/]+)/jobs/(\d+)(?:/)?$", parsed.path or "")
    if not match:
        return ""
    board_slug, job_id = match.groups()
    return f"greenhouse:{board_slug.lower()}:{job_id}"
