"""Pure route truth for the container registry client.

These helpers decide whether a row the container inferred from a board URL is
the row the repoint plan proved. They also own the fix version the manual-add
gate and the apply refusal both enforce. They do not perform I/O, so the client,
the gate and their tests share one small unit.

The two measured routes are an EU Lever board (``jobs.eu.lever.co`` uses
``api.eu.lever.co``; the US host answers 404) and a Teamtailor custom domain
(``careers.codewizards.io/jobs`` is tenant ``codewizards``, not ``jobs``).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

# The manual-add route fix ships in this build. The gate tool and the apply
# refusal read this one value, so they cannot disagree if the fix version moves.
MANUAL_ADD_FIX_VERSION = "0.3.080"

_VERSION_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)")

# The endpoint that must match for each adapter. A board can carry both an API URL
# and a listing URL; this is the one its runtime reads first.
_ROUTE_PRIMARY = {
    "lever": "api_url",
    "greenhouse": "api_url",
    "workable": "api_url",
    "smartrecruiters": "api_url",
    "ashby": "api_url",
    "teamtailor": "listing_url",
    "workday": "listing_url",
    "bamboohr": "listing_url",
}
_ROUTE_URL_FIELDS = ("api_url", "listing_url")


def version_tuple(value: str) -> tuple[int, int, int]:
    """Major, minor, patch. An unreadable version is (0, 0, 0), so it is refused."""
    match = _VERSION_RE.match(str(value or "").strip())
    if not match:
        return (0, 0, 0)
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def version_at_least(actual: str, minimum: str) -> bool:
    """True when ``actual`` is not older than ``minimum``."""
    return version_tuple(actual) >= version_tuple(minimum)


def _normalize_route_url(value: Any) -> str:
    """Scheme, host and path only. Query, trailing slash and case do not change a board."""
    text = str(value or "").strip()
    if not text:
        return ""
    parsed = urlsplit(text)
    if not parsed.scheme or not parsed.netloc:
        return text.rstrip("/").lower()
    # The registry treats host + tenant case-insensitively. SmartRecruiters
    # returns ``nvizziocreations`` for the planned ``NvizzioCreations``; that is
    # the same board, not a route defect.
    path = (parsed.path.rstrip("/") or "/").lower()
    return f"{parsed.scheme.lower()}://{parsed.netloc.lower()}{path}"


def _route_tenant(source: Mapping[str, Any]) -> str:
    for key in ("tenant", "account", "company_id", "slug"):
        value = str(source.get(key) or "").strip()
        if value:
            return value
    return ""


def route_problems(expected: Mapping[str, Any], source: Any) -> list[str]:
    """Differences between the planned route and the row the container inferred.

    The id check catches a different identity. This check catches the quieter case:
    the right id with the wrong host, such as an EU Lever board built against
    ``api.lever.co``, or a Teamtailor custom domain whose tenant became ``jobs``.
    """
    if not isinstance(source, Mapping):
        return ["manual response has no source row"]
    problems: list[str] = []
    expected_adapter = str(expected.get("adapter") or "").strip().lower()
    actual_adapter = str(source.get("adapter") or "").strip().lower()
    if expected_adapter and expected_adapter != actual_adapter:
        problems.append(f"adapter {actual_adapter or '(missing)'} != {expected_adapter}")
    expected_tenant = str(expected.get("tenant") or "").strip()
    actual_tenant = _route_tenant(source)
    if expected_tenant and actual_tenant and expected_tenant.lower() != actual_tenant.lower():
        problems.append(f"tenant {actual_tenant} != {expected_tenant}")
    primary = _ROUTE_PRIMARY.get(expected_adapter)
    for field in _ROUTE_URL_FIELDS:
        expected_url = str(expected.get(field) or "").strip()
        if not expected_url:
            continue
        actual_url = str(source.get(field) or "").strip()
        if not actual_url:
            if field == primary:
                problems.append(f"{field} missing")
            continue
        if _normalize_route_url(expected_url) != _normalize_route_url(actual_url):
            problems.append(f"{field} {actual_url} != {expected_url}")
    return problems


def needs_route_truth(route: Mapping[str, Any]) -> bool:
    """True when the plan depends on the Phase 1 EU Lever or Teamtailor fix."""
    adapter = str(route.get("adapter") or "").strip().lower()
    hosts = {
        (urlsplit(str(route.get(field) or "")).netloc or "").lower()
        for field in ("board_url", "api_url", "listing_url")
        if route.get(field)
    }
    if adapter == "lever" and {"jobs.eu.lever.co", "api.eu.lever.co"} & hosts:
        return True
    if adapter == "teamtailor":
        return bool(hosts) and all("teamtailor.com" not in host for host in hosts)
    return False


def build_slice_from_rows(payload: Any) -> dict[str, Any]:
    """Build a provider-board slice from proposed registry rows.

    The repoint plan already names the id, the board URL and the route it proved.
    This is the bridge from that row shape to the client's slice shape. Static rows
    are refused: a repoint slice exists to replace one with a provider board.
    """
    rows = payload.get("rows") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        raise SystemExit("rows file must be a list or an object with 'rows'")
    additions: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, row in enumerate(rows, 1):
        if not isinstance(row, Mapping):
            raise SystemExit(f"row {index}: not an object")
        source_id = str(row.get("id") or "").strip()
        adapter = str(row.get("adapter") or "").strip().lower()
        if not source_id:
            raise SystemExit(f"row {index}: missing id")
        if adapter not in _ROUTE_PRIMARY:
            raise SystemExit(f"row {index}: unsupported repoint adapter {adapter or '(missing)'}")
        url = str(
            row.get("board_url") or row.get("listing_url") or row.get("api_url") or ""
        ).strip()
        if not url:
            raise SystemExit(f"row {index}: no board URL")
        if source_id in seen:
            raise SystemExit(f"row {index}: duplicate id {source_id}")
        seen.add(source_id)
        route = {
            key: str(row.get(key) or "").strip()
            for key in ("adapter", "tenant", "api_url", "listing_url", "board_url")
            if str(row.get(key) or "").strip()
        }
        additions.append({"id": source_id, "boardUrl": url, "route": route})
    if not additions:
        raise SystemExit("rows file has no rows")
    return {"additions": additions, "retirements": []}
