"""A derived careers path is verified before the browser lane probes it.

A guess such as ``/careers`` or ``/join-us`` is our spelling, not a link the page
carried. Before it becomes a probe, fetch it once and keep it only when the host
answers with a real page. This is one rule for every derived path, not a per-source
exception, and it mirrors the settled-guess rule: a path that cannot answer is
dropped and remembered instead of probed.

Drop reasons:

* ``not_found`` - 404 or 410
* ``blocked`` - 403, 429 or 451 (bot or legal block)
* ``http_error`` - any other 4xx
* ``cross_host_redirect`` - the fetch lands on another registrable host

A 5xx or a transport error keeps the path: that is a limit of the moment, not an
answer about the path.

AI boundary owns: derived-path verdicts and the one-shot path resolver.
AI boundary implement in: this file; the lane counts keeps and drops.
AI boundary search before contracts: settled-guess filtering and the browser lane.
AI boundary verify: `python -m pytest tests/source_discovery/test_hosted_profile_guards.py -q`.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import httpx

from .recovery_url_planner import same_party_url
from .web_search_fetch import discovery_request_headers

DERIVED_PATH_NOT_FOUND = "not_found"
DERIVED_PATH_BLOCKED = "blocked"
DERIVED_PATH_HTTP_ERROR = "http_error"
DERIVED_PATH_CROSS_HOST = "cross_host_redirect"

_NOT_FOUND_STATUSES = frozenset({404, 410})
_BLOCKED_STATUSES = frozenset({403, 429, 451})

Resolver = Callable[..., tuple[str, int, str]]


@dataclass(frozen=True)
class DerivedPathVerdict:
    """What one verification fetch says about a derived path."""

    keep: bool
    reason: str = ""
    final_url: str = ""
    status: int = 0


def derived_path_verdict(
    *,
    requested_url: str,
    final_url: str,
    status: int,
) -> DerivedPathVerdict:
    """Classify one verification fetch. A real page keeps the path."""
    final_value = str(final_url or "")
    status_value = int(status or 0)
    if status_value in _NOT_FOUND_STATUSES:
        return DerivedPathVerdict(
            keep=False, reason=DERIVED_PATH_NOT_FOUND, final_url=final_value, status=status_value
        )
    if status_value in _BLOCKED_STATUSES:
        return DerivedPathVerdict(
            keep=False, reason=DERIVED_PATH_BLOCKED, final_url=final_value, status=status_value
        )
    if 400 <= status_value < 500:
        return DerivedPathVerdict(
            keep=False, reason=DERIVED_PATH_HTTP_ERROR, final_url=final_value, status=status_value
        )
    if final_value and not same_party_url(requested_url, final_value):
        return DerivedPathVerdict(
            keep=False, reason=DERIVED_PATH_CROSS_HOST, final_url=final_value, status=status_value
        )
    return DerivedPathVerdict(keep=True, final_url=final_value, status=status_value)


def resolve_derived_path(url: str, *, timeout_s: int) -> tuple[str, int, str]:
    """Fetch one path and report its final URL, status and error. Never raises."""
    try:
        timeout = float(max(1, int(timeout_s)))
        with httpx.Client(follow_redirects=True, max_redirects=10, timeout=timeout) as client:
            response = client.get(url, headers=discovery_request_headers())
            return str(response.url), int(response.status_code), ""
    except (httpx.HTTPError, ValueError) as exc:
        return "", 0, str(exc)


def verify_derived_path(
    url: str,
    *,
    timeout_s: int,
    resolver: Resolver | None = None,
) -> DerivedPathVerdict:
    """Resolve one derived path and classify the answer."""
    resolve = resolver or resolve_derived_path
    final_url, status, _error = resolve(url, timeout_s=timeout_s)
    return derived_path_verdict(
        requested_url=url,
        final_url=str(final_url or ""),
        status=int(status or 0),
    )
