"""Final provider-board probe run before failure retirement.

The probe uses the pipeline's resolved fetch callable, so it sees the same
TLS, headers and redirect behavior as a real fetch. A board that answers any
probe URL is alive and is not retired. A private or disabled board fails both
its board root and its data URL with a terminal HTTP status. Temporary
failures (timeouts, network errors, 5xx) leave the board active for retry.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.common.greenhouse_identity import greenhouse_row_api_url
from src.jobs.common.http import HttpStatusError
from src.jobs.text_utils import clean_text, normalize_url
from src.lever_board_urls import lever_api_url, lever_board_url
from src.shared.utils import now_iso

_ROOT_FIELDS = ("board_url", "listing_url", "careersUrl", "currentUrl", "url")
_DATA_FIELDS = (
    "api_url",
    "feed_url",
    "board_url",
    "listing_url",
    "careersUrl",
    "currentUrl",
    "url",
)
_TERMINAL_HTTP_STATUSES = frozenset({401, 403, 404, 410})
# Adapters whose canonical data endpoint is already defined by an existing leaf.
_GREENHOUSE_ROW_FIELDS = ("host", "api_url", "careersUrl", "board_url", "listing_url", "url")


def _http_url(value: Any) -> str:
    text = clean_text(value)
    return text if text.startswith(("http://", "https://")) else ""


def _first_url(row: Mapping[str, Any], fields: tuple[str, ...]) -> str:
    for field in fields:
        value = _http_url(row.get(field))
        if value:
            return value
    return ""


def _origin_url(raw_url: str) -> str:
    parsed = urlparse(clean_text(raw_url))
    if not parsed.scheme or not parsed.netloc:
        return ""
    return f"{parsed.scheme}://{parsed.netloc}/"


def _host_from_url(raw_url: str) -> str:
    parsed = urlparse(clean_text(raw_url))
    return parsed.netloc.strip().lower() if parsed.scheme and parsed.netloc else ""


def _bamboohr_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    site = (
        _first_url(row, ("listing_url", "currentUrl", "careersUrl", "api_url", "url")) or data_url
    )
    parsed = urlparse(site)
    if parsed.scheme and parsed.netloc:
        base = f"{parsed.scheme}://{parsed.netloc}"
        return f"{base}/careers", f"{base}/careers/list"
    return _first_url(row, ("listing_url", "currentUrl", "careersUrl")), data_url


def _greenhouse_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    slug = clean_text(row.get("slug"))
    if not slug:
        return "", data_url
    root = _first_url(row, ("listing_url", "careersUrl", "currentUrl", "board_url", "url"))
    if not root:
        root = f"https://boards.greenhouse.io/{slug}"
    greenhouse_row = {key: row.get(key) for key in _GREENHOUSE_ROW_FIELDS}
    return root, greenhouse_row_api_url(slug, greenhouse_row)


def _lever_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    account = clean_text(row.get("account")) or clean_text(row.get("slug"))
    if not account:
        return "", data_url
    host = clean_text(row.get("host")) or _host_from_url(
        _first_url(row, ("listing_url", "careersUrl", "currentUrl", "api_url", "url")) or data_url
    )
    return lever_board_url(host, account), lever_api_url(host, account)


def _workable_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    account = clean_text(row.get("account")) or clean_text(row.get("slug"))
    if not account:
        return "", data_url
    root = f"https://apply.workable.com/{account}"
    data = data_url or f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true"
    return root, data


def _smartrecruiters_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    company = clean_text(row.get("company_id")) or clean_text(row.get("slug"))
    if not company:
        return "", data_url
    root = f"https://jobs.smartrecruiters.com/{company}"
    data = data_url or f"https://api.smartrecruiters.com/v1/companies/{company}/postings"
    return root, data


def _breezy_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    root = _first_url(row, ("listing_url", "board_url"))
    if not root:
        candidate = _first_url(row, ("careersUrl", "currentUrl", "url"))
        root = candidate if normalize_url(candidate) != normalize_url(data_url) else ""
    origin = _origin_url(data_url) or _origin_url(root)
    if not root:
        root = origin
    if origin and (
        not data_url
        or normalize_url(data_url) == normalize_url(root)
        or not data_url.rstrip("/").endswith("/json")
    ):
        data_url = f"{origin.rstrip('/')}/json"
    return root, data_url


def _teamtailor_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    data = data_url or _first_url(
        row, ("listing_url", "currentUrl", "careersUrl", "board_url", "url")
    )
    return _origin_url(data), data


def _origin_board_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    return _origin_url(data_url), data_url


def _personio_urls(row: Mapping[str, Any], data_url: str) -> tuple[str, str]:
    root = _first_url(row, ("careersUrl", "currentUrl", "listing_url")) or _origin_url(data_url)
    return root, data_url


_ADAPTER_URL_BUILDERS: dict[str, Callable[[Mapping[str, Any], str], tuple[str, str]]] = {
    "bamboohr": _bamboohr_urls,
    "greenhouse": _greenhouse_urls,
    "lever": _lever_urls,
    "workable": _workable_urls,
    "smartrecruiters": _smartrecruiters_urls,
    "breezy": _breezy_urls,
    "teamtailor": _teamtailor_urls,
    "pinpoint": _origin_board_urls,
    "recruitee": _origin_board_urls,
    "personio": _personio_urls,
}


def _fallback_root_url(row: Mapping[str, Any], data_url: str) -> str:
    root = next(
        (
            candidate
            for field in _ROOT_FIELDS
            if (candidate := _http_url(row.get(field)))
            and normalize_url(candidate) != normalize_url(data_url)
        ),
        "",
    )
    return root or (_origin_url(data_url) if data_url else "")


def provider_board_probe_urls(row: Mapping[str, Any]) -> list[dict[str, str]]:
    """Return the board root and data URL probes for one active registry row."""
    adapter = clean_text(row.get("adapter")).lower()
    data_url = _first_url(row, _DATA_FIELDS)
    builder = _ADAPTER_URL_BUILDERS.get(adapter)
    root_url = ""
    if builder is not None:
        root_url, data_url = builder(row, data_url)
    if not root_url:
        root_url = _fallback_root_url(row, data_url)
    return [
        {"kind": kind, "url": url}
        for kind, url in (("root", root_url), ("data", data_url))
        if normalize_url(url)
    ]


def _probe_target(
    fetch_text: Callable[[str, int], str], url: str, timeout_s: int
) -> tuple[bool, bool, str]:
    try:
        fetch_text(url, timeout_s)
        return True, False, ""
    except HttpStatusError as exc:
        terminal = int(getattr(exc, "code", 0) or 0) in _TERMINAL_HTTP_STATUSES
        return False, terminal, clean_text(str(exc))[:300]
    except Exception as exc:
        # A failed probe is evidence, never a reason to abort finalization.
        return False, False, clean_text(str(exc))[:300]


def probe_provider_board(
    row: Mapping[str, Any],
    fetch_text: Callable[[str, int], str],
    *,
    timeout_s: int,
) -> dict[str, Any]:
    """Fetch the root and data probes once through the real fetch callable."""
    targets = provider_board_probe_urls(row)
    probed: list[dict[str, Any]] = []
    cache: dict[str, tuple[bool, bool, str]] = {}
    for target in targets:
        url = target["url"]
        key = normalize_url(url).rstrip("/")
        if key not in cache:
            cache[key] = _probe_target(fetch_text, url, int(timeout_s))
        ok, terminal_failure, error = cache[key]
        probed.append({**target, "ok": ok, "terminalFailure": terminal_failure, "error": error})
    answered = any(item["ok"] for item in probed)
    kinds = {item["kind"] for item in probed}
    complete = {"root", "data"} <= kinds
    terminal = (
        complete
        and not answered
        and bool(probed)
        and all(item["terminalFailure"] for item in probed)
    )
    errors = [f"{item['kind']} {item['url']}: {item['error']}" for item in probed if not item["ok"]]
    return {
        "complete": complete,
        "answered": answered,
        "terminal": terminal,
        "probedAt": now_iso(),
        "targets": probed,
        "error": "" if answered or not probed else "; ".join(errors)[:800],
    }
