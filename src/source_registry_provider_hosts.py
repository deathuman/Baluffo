"""Provider host conventions shared by board identity and cleanup dedupe.

Board identity uses these tables to extract a tenant from a provider URL, and
sheet-cleanup duplicate checks use them to decide which adapters own a target
host and whether a host can be shared by unrelated tenants.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from urllib.parse import urlparse

HOST_TENANT_SUFFIXES = (
    (".recruitee.com", "recruitee"),
    (".bamboohr.com", "bamboohr"),
    (".breezy.hr", "breezy"),
    (".pinpointhq.com", "pinpoint"),
    (".applytojob.com", "jazzhr"),
    (".jobs.personio.com", "personio"),
    (".jobs.personio.de", "personio"),
    (".personio.com", "personio"),
    (".personio.de", "personio"),
    (".phenompeople.com", "phenom"),
    (".myworkdayjobs.com", "workday"),
)

PROVIDER_URL_HOST_SUFFIXES = (
    ("ashbyhq.com", "ashby"),
    ("greenhouse.io", "greenhouse"),
    ("lever.co", "lever"),
    ("workable.com", "workable"),
    ("smartrecruiters.com", "smartrecruiters"),
    ("dover.com", "dover"),
    ("teamtailor.com", "teamtailor"),
    ("dayforcehcm.com", "dayforce"),
)

PINPOINT_NON_TENANTS = frozenset({"app", "api", "www", "boards"})

ORACLE_SITE_RE = re.compile(r"/sites/([^/?#]+)", re.IGNORECASE)


def host_has_suffix(host: str, suffix: str) -> bool:
    return host == suffix or host.endswith(f".{suffix}")


def host_suffix_tenant(host: str) -> tuple[str, str]:
    for suffix, adapter in HOST_TENANT_SUFFIXES:
        if host_has_suffix(host, suffix.lstrip(".")):
            prefix = host[: -len(suffix)] if host.endswith(suffix) else ""
            return adapter, prefix
    return "", ""


def host_and_segments(url: str) -> tuple[str, list[str]]:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower().removeprefix("www.")
    segments = [part.lower() for part in (parsed.path or "").split("/") if part]
    return host, segments


def provider_adapters_for_host(host: str, segments: Sequence[str] = ()) -> set[str]:
    """Return provider adapters whose board host convention matches ``host``.

    Only the host shape is checked; tenant extraction stays in ``board_identity``.
    ``segments`` lets Oracle HCM require its ``/sites/`` path marker.
    """
    if not host:
        return set()
    adapters = {
        adapter for suffix, adapter in PROVIDER_URL_HOST_SUFFIXES if host_has_suffix(host, suffix)
    }
    suffix_adapter, _prefix = host_suffix_tenant(host)
    if suffix_adapter:
        adapters.add(suffix_adapter)
    if host_has_suffix(host, "oraclecloud.com") and ORACLE_SITE_RE.search("/" + "/".join(segments)):
        adapters.add("oracle_hcm")
    return adapters


def provider_adapters_for_url(url: str) -> set[str]:
    try:
        host, segments = host_and_segments(url)
    except ValueError:
        return set()
    return provider_adapters_for_host(host, segments)
