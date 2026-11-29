from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.text_utils import normalize_url

# The API host each region fetches from: the region's endpoint template is built on
# it, and a pasted API URL names the board in its path, so it is an endpoint host too.
_GREENHOUSE_API_HOST_REGIONS = {
    "boards-api.greenhouse.io": "us",
    # The EU board host also serves the EU Job Board API; there is no
    # separate boards-api.eu host in public DNS.
    "boards.eu.greenhouse.io": "eu",
}
_GREENHOUSE_JOBS_URL_TEMPLATES = {
    region: f"https://{host}/v1/boards/{{slug}}/jobs?content=true"
    for host, region in _GREENHOUSE_API_HOST_REGIONS.items()
}
# Public name: the jobs_fetcher compatibility surface exports it.
GREENHOUSE_JOBS_URL_TEMPLATE = _GREENHOUSE_JOBS_URL_TEMPLATES["us"]
# The API host of every region: an authoritative board endpoint, so a board's dead
# memo and its region both key on it.
GREENHOUSE_API_HOSTS = tuple(_GREENHOUSE_API_HOST_REGIONS)
# Not board pages, but a pasted URL on one still names the board in its path.
GREENHOUSE_ENDPOINT_HOSTS = ("jobs.greenhouse.io", *GREENHOUSE_API_HOSTS)

# Board page host -> the region that serves it. Every set, pattern row and endpoint
# below derives from these tables, so a new host is one line here and nothing else.
GREENHOUSE_BOARD_HOST_REGIONS = {
    "boards.greenhouse.io": "us",
    "job-boards.greenhouse.io": "us",
    "boards.eu.greenhouse.io": "eu",
    "job-boards.eu.greenhouse.io": "eu",
}
GREENHOUSE_BOARD_HOSTS = frozenset(GREENHOUSE_BOARD_HOST_REGIONS)
_GREENHOUSE_US_HOSTS = frozenset(
    host for host, region in GREENHOUSE_BOARD_HOST_REGIONS.items() if region == "us"
)
_GREENHOUSE_HOST_REGIONS = {**GREENHOUSE_BOARD_HOST_REGIONS, **_GREENHOUSE_API_HOST_REGIONS}


def _region_for(host: Any) -> str:
    return _GREENHOUSE_HOST_REGIONS.get(str(host or "").strip().lower().rstrip("."), "us")


def _api_url(slug: Any, region: str) -> str:
    return _GREENHOUSE_JOBS_URL_TEMPLATES[region].format(slug=slug)


def greenhouse_board_api_url(slug: Any, host: Any = "") -> str:
    """The board JSON endpoint for ``slug`` on the API host that serves ``host``.

    A host the table does not know falls back to the US endpoint, which is what a
    caller without a board URL means.
    """
    return _api_url(slug, _region_for(host))


def greenhouse_row_api_url(slug: Any, row: Mapping[str, Any]) -> str:
    """The endpoint for a registry row, from the host or URL evidence it carries.

    ``host`` is the board fact; ``api_url`` is derived and can still be the US
    endpoint on a row written before the EU fix, so any non-US host or URL wins
    over it.
    """
    regions = [_region_for(row.get("host"))]
    regions.extend(
        _region_for(urlparse(str(row.get(key) or "")).netloc)
        for key in ("api_url", "careersUrl", "board_url", "listing_url", "url")
    )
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
