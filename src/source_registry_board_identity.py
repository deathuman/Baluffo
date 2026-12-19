"""Board identity for registry writes.

Two registry rows are the same board when they name the same adapter and the
same tenant.  The locator field must not decide: Ashby publishes one board as
``api_url`` and as ``board_url``, and both must compare equal.  Static rows are
the exception: their board *is* the page, so the page URL is canonicalised
instead (scheme, ``www``, fragment and trailing slash are ignored).

This leaf is deliberately small and shared.  Discovery, the provider-migration
staging import, manual registration, and approval all use it, so a later rule
cannot grow a second identity rule that disagrees with this one.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any
from urllib.parse import urlparse

from src.source_registry_identity import (
    canonicalize_careers_url,
    source_identity,
    static_listing_url_alias,
)
from src.source_registry_provider_hosts import (
    ORACLE_SITE_RE as _ORACLE_SITE_RE,
)
from src.source_registry_provider_hosts import (
    PINPOINT_NON_TENANTS as _PINPOINT_NON_TENANTS,
)
from src.source_registry_provider_hosts import (
    host_and_segments as _host_and_segments,
)
from src.source_registry_provider_hosts import (
    host_suffix_tenant as _host_suffix_tenant,
)
from src.source_registry_provider_hosts import (
    provider_adapters_for_host as _provider_adapters_for_host,
)

_LOCATOR_FIELDS = (
    "api_url",
    "feed_url",
    "board_url",
    "listing_url",
    "url",
    "careersUrl",
    "endpointUrl",
    "finalUrl",
)

_TENANT_FIELDS = {
    "ashby": ("slug", "tenant"),
    "bamboohr": ("subdomain", "tenant"),
    "breezy": ("subdomain", "tenant"),
    "dayforce": ("tenant", "company"),
    "dover": ("slug", "tenant"),
    "greenhouse": ("slug", "tenant"),
    "jazzhr": ("subdomain", "tenant"),
    "lever": ("account", "tenant"),
    "oracle_hcm": ("site_path", "site", "tenant"),
    "personio": ("subdomain", "tenant"),
    "phenom": ("subdomain", "tenant"),
    "pinpoint": ("subdomain", "tenant"),
    "recruitee": ("subdomain", "tenant"),
    "smartrecruiters": ("company_id", "tenant"),
    "workable": ("account", "tenant"),
    "workday": ("tenant",),
}

_MULTI_PART_ROOT_SUFFIXES = frozenset(
    {
        "ac.uk",
        "co.id",
        "co.il",
        "co.in",
        "co.jp",
        "co.ke",
        "co.kr",
        "co.nz",
        "co.th",
        "co.uk",
        "co.za",
        "com.ar",
        "com.au",
        "com.br",
        "com.cn",
        "com.eg",
        "com.hk",
        "com.mx",
        "com.my",
        "com.ng",
        "com.ph",
        "com.pl",
        "com.ru",
        "com.sa",
        "com.sg",
        "com.tr",
        "com.tw",
        "com.ua",
        "com.vn",
        "gov.uk",
        "org.uk",
    }
)

_WORKDAY_LOCALES = frozenset({"en-us", "en-gb", "en-ca", "fr-fr", "de-de"})

# Shared ATS platforms host unrelated studios, so their registrable root is
# never a studio family signal.  Chaining two pages here would merge distinct
# boards (or flag a real tenant's page as a duplicate of another tenant).
SHARED_ATS_ROOT_DOMAINS = frozenset(
    {
        "bamboohr.com",
        "myworkdayjobs.com",
        "dover.com",
        "smartrecruiters.com",
        "breezy.hr",
        "greenhouse.io",
        "lever.co",
        "ashbyhq.com",
        "workable.com",
        "teamtailor.com",
        "recruitee.com",
        "pinpointhq.com",
    }
)

_ASHBY_API_RE = re.compile(r"/posting-api/job-board/([^/?#]+)", re.IGNORECASE)
_GREENHOUSE_API_RE = re.compile(r"/v1/boards/([^/?#]+)", re.IGNORECASE)
_LEVER_API_RE = re.compile(r"/v0/postings/([^/?#]+)", re.IGNORECASE)
_WORKABLE_API_RE = re.compile(r"/(?:api/v1/widget/)?accounts/([^/?#]+)", re.IGNORECASE)
_SMART_API_RE = re.compile(r"/v1/companies/([^/?#]+)", re.IGNORECASE)
_DOVER_API_RE = re.compile(r"/careers-page-slug/([^/?#]+)", re.IGNORECASE)


def _text(value: Any) -> str:
    return str(value or "").strip()


def _adapter(row: Mapping[str, Any]) -> str:
    return _text(row.get("adapter")).lower()


def _row_urls(row: Mapping[str, Any]) -> list[str]:
    urls: list[str] = []
    for key in _LOCATOR_FIELDS:
        value = _text(row.get(key))
        if value.startswith(("http://", "https://")):
            urls.append(value)
    pages = row.get("pages")
    if isinstance(pages, list):
        for value in pages:
            text = _text(value)
            if text.startswith(("http://", "https://")):
                urls.append(text)
    row_id = _text(row.get("id") or row.get("sourceId") or row.get("source_id"))
    if row_id.startswith(("http://", "https://")):
        urls.append(row_id)
    elif ":" in row_id:
        candidate = row_id.split(":", 2)[2] if len(row_id.split(":", 2)) == 3 else ""
        if candidate.startswith(("http://", "https://")):
            urls.append(candidate)
    return list(dict.fromkeys(urls))


def _tenant_from_id(row: Mapping[str, Any], adapter: str) -> str:
    """Read the tenant from ``adapter:field:value`` registry ids.

    Many canonical rows carry only their id, not the original locator field.
    Without this, every ``lever:account:studio`` row would have no identity.
    """
    row_id = _text(row.get("id") or row.get("sourceId") or row.get("source_id"))
    parts = row_id.split(":", 2)
    if len(parts) != 3 or parts[0].strip().lower() != adapter:
        return ""
    field = parts[1].strip().lower()
    value = parts[2].strip().lower()
    if field in {
        "slug",
        "account",
        "company_id",
        "subdomain",
        "tenant",
        "site_path",
        "client_namespace",
    }:
        if adapter == "pinpoint" and value in _PINPOINT_NON_TENANTS:
            return ""
        return value
    return ""


def _explicit_tenant(row: Mapping[str, Any], adapter: str) -> str:
    for key in _TENANT_FIELDS.get(adapter, ("tenant",)):
        value = _text(row.get(key)).lower()
        if not value:
            continue
        # ``app`` is the platform's own service label on Pinpoint, not a tenant.
        if adapter == "pinpoint" and value in _PINPOINT_NON_TENANTS:
            continue
        return value
    return _tenant_from_id(row, adapter)


def _first_segment(segments: Sequence[str], *, skip: Iterable[str] = ()) -> str:
    blocked = {str(item).lower() for item in skip}
    return next((segment for segment in segments if segment not in blocked), "")


def _workday_site(segments: Sequence[str]) -> str:
    # CXS API: /wday/cxs/{tenant}/{site}/jobs. Board URL: /{site}.
    if len(segments) >= 4 and segments[:2] == ["wday", "cxs"]:
        return segments[3]
    return _first_segment(segments, skip=_WORKDAY_LOCALES)


def _segment_after(segments: Sequence[str], marker: str) -> str:
    for index, segment in enumerate(segments):
        if segment == marker and index + 1 < len(segments):
            return segments[index + 1]
    return ""


def _api_path_tenant(segments: Sequence[str], pattern: re.Pattern[str]) -> str:
    match = pattern.search("/" + "/".join(segments))
    return match.group(1).lower() if match else ""


def _ashby_tenant(host: str, segments: Sequence[str]) -> str | None:
    tenant = _api_path_tenant(segments, _ASHBY_API_RE)
    if tenant:
        return tenant
    return _first_segment(segments) if "ashby" in _provider_adapters_for_host(host) else None


def _greenhouse_tenant(host: str, segments: Sequence[str]) -> str | None:
    tenant = _api_path_tenant(segments, _GREENHOUSE_API_RE)
    if tenant:
        return tenant
    return _first_segment(segments) if "greenhouse" in _provider_adapters_for_host(host) else None


def _lever_tenant(host: str, segments: Sequence[str]) -> str | None:
    tenant = _api_path_tenant(segments, _LEVER_API_RE)
    if tenant:
        return tenant
    return _first_segment(segments) if "lever" in _provider_adapters_for_host(host) else None


def _workable_tenant(host: str, segments: Sequence[str]) -> str | None:
    tenant = _api_path_tenant(segments, _WORKABLE_API_RE)
    if tenant:
        return tenant
    if host == "apply.workable.com":
        return _first_segment(segments)
    if host != "workable.com" and "workable" in _provider_adapters_for_host(host):
        return host.split(".", 1)[0]
    return None


def _smartrecruiters_tenant(host: str, segments: Sequence[str]) -> str | None:
    tenant = _api_path_tenant(segments, _SMART_API_RE)
    if tenant:
        return tenant
    return (
        _first_segment(segments) if "smartrecruiters" in _provider_adapters_for_host(host) else None
    )


def _dover_tenant(host: str, segments: Sequence[str]) -> str:
    tenant = _api_path_tenant(segments, _DOVER_API_RE)
    if tenant:
        return tenant
    return (
        _segment_after(segments, "jobs")
        or _segment_after(segments, "apply")
        or _first_segment(segments)
    )


def _oracle_tenant(host: str, segments: Sequence[str]) -> str:
    tenant = _api_path_tenant(segments, _ORACLE_SITE_RE)
    if tenant:
        return tenant
    return _first_segment(segments)


def _teamtailor_tenant(host: str, segments: Sequence[str]) -> str:
    if host != "teamtailor.com" and "teamtailor" in _provider_adapters_for_host(host):
        return host.split(".", 1)[0]
    return f"{host}/{'/'.join(segments)}" if segments else host


_PROVIDER_TENANT_PARSERS: dict[str, Callable[[str, Sequence[str]], str | None]] = {
    "ashby": _ashby_tenant,
    "dover": _dover_tenant,
    "greenhouse": _greenhouse_tenant,
    "lever": _lever_tenant,
    "oracle_hcm": _oracle_tenant,
    "smartrecruiters": _smartrecruiters_tenant,
    "teamtailor": _teamtailor_tenant,
    "workable": _workable_tenant,
}


def _host_suffix_provider_tenant(
    adapter: str, suffix_adapter: str, suffix_prefix: str, segments: Sequence[str]
) -> str:
    if adapter == "workday":
        site = _workday_site(segments)
        # Keep ``intel.wd1``, not just ``wd1``: two studios share the wdN label.
        return f"{suffix_prefix}:{site}" if site else suffix_prefix
    if adapter == "dayforce":
        tenant = _first_segment(segments, skip=_WORKDAY_LOCALES)
        if tenant:
            return tenant
        return suffix_prefix if suffix_prefix not in {"jobs", "app", "www"} else ""
    if adapter == "oracle_hcm":
        return _segment_after(segments, "sites")
    if suffix_adapter != adapter:
        return ""
    if adapter == "pinpoint" and suffix_prefix in _PINPOINT_NON_TENANTS:
        return ""
    return suffix_prefix.rsplit(".", 1)[-1] if suffix_prefix else ""


def _provider_tenant(
    adapter: str, host: str, segments: Sequence[str], row: Mapping[str, Any]
) -> str:
    # Workday needs the host and site together. A ``tenant`` field alone would
    # merge every site a studio runs, so the URL wins whenever it is present.
    explicit = "" if adapter == "workday" and host else _explicit_tenant(row, adapter)
    if explicit:
        return explicit

    suffix_adapter, suffix_prefix = _host_suffix_tenant(host)
    if suffix_adapter:
        return _host_suffix_provider_tenant(adapter, suffix_adapter, suffix_prefix, segments)

    parser = _PROVIDER_TENANT_PARSERS.get(adapter)
    if parser is not None:
        tenant = parser(host, segments)
        if tenant is not None:
            return tenant

    # Unknown/adapter-custom boards keep the full path: two real boards can
    # share a host, and a first-segment key would merge them.
    if host:
        return f"{host}/{'/'.join(segments)}" if segments else host
    return _first_segment(segments)


def _static_provider_identity(url: str) -> str:
    """Provider ``adapter:tenant`` for a static row served by a provider host.

    A static row on ``studio.bamboohr.com`` and a native ``bamboohr`` row for
    the same tenant are one board even though the first names a page and the
    second names an adapter.  The page URL remains the fallback when the host
    names no tenant (a bare platform root, for example).
    """
    if not url:
        return ""
    host, segments = _host_and_segments(url)
    if not host:
        return ""
    adapters = _provider_adapters_for_host(host, segments)
    if not adapters:
        return ""
    suffix_adapter, _suffix_prefix = _host_suffix_tenant(host)
    ordered = ([suffix_adapter] if suffix_adapter in adapters else []) + sorted(
        adapters - ({suffix_adapter} if suffix_adapter else set())
    )
    for provider_adapter in ordered:
        tenant = _provider_tenant(provider_adapter, host, segments, {})
        if tenant:
            return f"{provider_adapter}:{tenant}"
    return ""


def board_identity(row: Mapping[str, Any]) -> str:
    """Stable identity for one registry row, or ``""`` when it cannot be named.

    Provider identity is ``adapter + tenant``; API and board locators for the
    same tenant collapse.  Static identity is the canonical page URL, except
    when the page is on a provider host: then it derives the same
    ``adapter:tenant`` identity as the native provider row, so cross-form
    duplicates are caught.  Two different non-provider pages on one host stay
    apart while URL variants collapse.
    """
    if not isinstance(row, Mapping):
        return ""
    adapter = _adapter(row)
    urls = _row_urls(row)
    if adapter == "static":
        url = urls[0] if urls else ""
        provider_identity = _static_provider_identity(url)
        if provider_identity:
            return provider_identity
        canonical = static_listing_url_alias(url) or canonicalize_careers_url(url)
        if canonical:
            return f"static:{canonical}"
        return (
            f"static:{_text(row.get('id') or row.get('sourceId') or row.get('source_id')).lower()}"
        )
    if not adapter:
        return ""

    # A generic API endpoint (``app.pinpointhq.com/postings.json``) can have no
    # tenant while the board URL beside it does. Try each URL and keep the one
    # that names a tenant; never fall back to the display label.
    for url in [*urls, ""]:
        host, segments = _host_and_segments(url) if url else ("", [])
        tenant = _provider_tenant(adapter, host, segments, row)
        if tenant:
            return f"{adapter}:{tenant}"
    return ""


def board_hosts(row: Mapping[str, Any]) -> tuple[str, ...]:
    """Hosts named by a row's own URL fields, lowercased and ``www``-stripped.

    Two rows on one host are the same board served twice, even when one names a
    provider tenant and the other names the page.  Used where the registry needs
    host identity rather than the full board key.
    """
    if not isinstance(row, Mapping):
        return ()
    hosts = [(urlparse(url).hostname or "").lower().removeprefix("www.") for url in _row_urls(row)]
    return tuple(dict.fromkeys(host for host in hosts if host))


def find_active_host_duplicate(
    row: Mapping[str, Any], *, active_rows: Sequence[Mapping[str, Any]] = ()
) -> dict[str, Any] | None:
    """Return the first active provider row sharing a host with a static pending row.

    A static page on an active provider host is the remaining duplicate shape;
    provider tenants are separated by :func:`board_identity`.  Non-static rows
    are left to board identity so two tenants on one shared ATS host stay
    distinct, and static studio pages with separate paths on one host stay apart.
    """
    if _adapter(row) != "static":
        return None
    hosts = set(board_hosts(row))
    if not hosts:
        return None
    for candidate in active_rows:
        if not isinstance(candidate, Mapping):
            continue
        candidate_adapter = _adapter(candidate)
        if not candidate_adapter or candidate_adapter == "static":
            continue
        if hosts & set(board_hosts(candidate)):
            return dict(candidate)
    return None


def static_root_domain(row: Mapping[str, Any]) -> str:
    """Return the registrable root host for a static row, or ``""``.

    The chain view needs ``digital-legends.com`` and
    ``careers.digital-legends.com`` to name the same family while leaving the
    exact-page identity in :func:`board_identity` untouched.  A small suffix
    table keeps the common two-level public suffixes intact without adding a
    dependency for a review-only projection.
    """
    adapter = _adapter(row)
    if adapter and adapter != "static":
        return ""
    urls = _row_urls(row)
    if not urls:
        return ""
    host = (urlparse(urls[0]).hostname or "").lower().strip(".")
    if not host:
        return ""
    host = host.removeprefix("www.")
    labels = [label for label in host.split(".") if label]
    if len(labels) < 2:
        return "" if host == "personio" else host
    suffix = ".".join(labels[-2:])
    root = (
        ".".join(labels[-3:])
        if suffix in _MULTI_PART_ROOT_SUFFIXES and len(labels) >= 3
        else ".".join(labels[-2:])
    )
    if root in SHARED_ATS_ROOT_DOMAINS or root.startswith("personio."):
        return ""
    return root


def chain_identity(row: Mapping[str, Any]) -> tuple[str, str, str]:
    """Return ``(signal, key, label)`` for a pending-row duplicate chain.

    Static rows chain on their root domain, never their page URL: two real
    Microsoft search pages stay separate exact boards but name the same family.
    Provider rows chain on adapter plus tenant, so different tenants and
    different adapters stay apart.  Rows with no usable family signal return
    empty strings and are not chained.
    """
    if not isinstance(row, Mapping):
        return "", "", ""
    adapter = _adapter(row)
    if adapter == "static" or not adapter:
        root = static_root_domain(row)
        if root:
            return "same_root_domain", f"static:root:{root}", root
        return "", "", ""
    identity = board_identity(row)
    if not identity:
        return "", "", ""
    tenant = identity.split(":", 1)[1] if ":" in identity else identity
    return "same_adapter_tenant", f"provider:{identity}", f"{adapter}:{tenant}"


def find_board_duplicate(
    row: Mapping[str, Any],
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
    exclude_ids: Iterable[str] = (),
) -> tuple[dict[str, Any] | None, str]:
    """Return ``(matched_row, bucket)`` for the first board duplicate.

    ``exclude_ids`` lets an approval skip the pending row being approved, so a
    row never matches itself.  The caller decides what to do with the match; this
    function never mutates either row.
    """
    key = board_identity(row)
    if not key:
        return None, ""
    excluded = {str(value).strip().lower() for value in exclude_ids if str(value).strip()}
    for bucket, rows in (("active", active_rows), ("pending", pending_rows)):
        for candidate in rows:
            if not isinstance(candidate, Mapping):
                continue
            candidate_id = source_identity(dict(candidate))
            if candidate_id in excluded:
                continue
            if board_identity(candidate) == key:
                return dict(candidate), bucket
    return None, ""


def filter_new_registry_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Split new rows into writeable rows and board duplicates.

    Each duplicate carries ``matchedSourceId``, ``matchedState`` and
    ``reason="duplicate_of_existing"`` so a run report or approval reply can say
    what it matched.  Existing rows are only read, never changed.
    """
    kept: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        matched, bucket = find_board_duplicate(
            row,
            active_rows=active_rows,
            pending_rows=[*pending_rows, *kept],
        )
        if matched is not None:
            skipped.append(
                {
                    **dict(row),
                    "reason": "duplicate_of_existing",
                    "matchedSourceId": source_identity(matched),
                    "matchedState": bucket,
                }
            )
            continue
        kept.append(dict(row))
    return kept, skipped


__all__ = [
    "board_hosts",
    "board_identity",
    "chain_identity",
    "filter_new_registry_rows",
    "SHARED_ATS_ROOT_DOMAINS",
    "find_active_host_duplicate",
    "find_board_duplicate",
    "static_root_domain",
]
