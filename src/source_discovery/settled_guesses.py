"""Settled answers for guessed careers paths, so the browser lane stops re-probing them.

A guessed path is a spelling the pipeline tried rather than a link a page carried:
``/careers``, ``/jobs``, ``/join-us``, ``/work-with-us`` and the other recovery
spellings. When one already answered 404/410, or its board already settled with zero
jobs, probing it again can only spend a probe and miss. The answer is kept in three
places, and this module reads all of them:

* the GameDevMap audit artifact's ``rejectedForActivation`` rows (probe failures),
* its ``zeroJobCandidates`` (a board that answered with no openings),
* its ``failures`` rows from the audit's own recovery-wave fetches,
* the probe-failure memory quarantine (DNS/SSL/zero-jobs classes).

The rule is general: one documented spelling set, one predicate, every row filtered
before it reaches a probe.

AI boundary owns: guessed-path spelling set, settled-answer keys, and the static-row partition.
AI boundary implement in: this file; the audit lane supplies its artifact and memory.
AI boundary search before contracts: GameDevMap browser recovery analysis and the recovery URL planner.
AI boundary verify: `python -m pytest tests/source_discovery/test_hosted_profile_guards.py -q`.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

from src.source_registry import source_identity

from .hosted_profile_hosts import hosted_profile_host
from .page_analysis import is_careers_landing_url

# The audit's own recovery spellings plus the singular spelling sites use. Kept as a
# set, not per source: every adapter that guesses a careers path guesses from here.
GUESS_PATHS: frozenset[str] = frozenset(
    {
        "/careers",
        "/career",
        "/jobs",
        "/join-us",
        "/work-with-us",
        "/company/careers",
        "/about/careers",
    }
)

# Only a definite HTTP status settles a guessed path. Access blocks (403/429) and
# dropped connections are transient or outside our control, so they stay probeable.
_SETTLED_STATUS_RE = re.compile(r"\b(?:404|410)\b")


@dataclass
class SettledGuesses:
    """Answers the audit already has, by URL key and by candidate identity."""

    url_keys: set[str] = field(default_factory=set)
    identities: set[str] = field(default_factory=set)

    def __bool__(self) -> bool:
        return bool(self.url_keys or self.identities)


def candidate_url(row: dict[str, Any]) -> str:
    return str(
        row.get("careersUrl")
        or row.get("listing_url")
        or row.get("url")
        or row.get("api_url")
        or row.get("board_url")
        or ""
    ).strip()


def probe_key(url: str) -> str:
    """Host plus path, scheme-free and case-folded: one key per probed board URL."""
    try:
        parsed = urlparse(str(url or ""))
    except ValueError:
        return ""
    host = (parsed.hostname or "").lower().removeprefix("www.")
    if not host:
        return ""
    path = (parsed.path or "/").rstrip("/").lower() or "/"
    return f"{host}{path}"


def is_guess_path(url: str) -> bool:
    """True for a derived careers spelling: the short set plus the landing family."""
    try:
        path = (urlparse(str(url or "")).path or "/").strip().lower()
    except ValueError:
        return False
    normalized = "/" + path.strip("/")
    return normalized in GUESS_PATHS or is_careers_landing_url(url)


def _is_settled_status(error: str) -> bool:
    return bool(_SETTLED_STATUS_RE.search(str(error or "")))


def _add_guess_key(keys: set[str], url: str) -> None:
    key = probe_key(url)
    if key and is_guess_path(url):
        keys.add(key)


def _settled_from_quarantine(identities: set[str]) -> set[str]:
    """URL keys from quarantine identities such as `static:listing_url:<url>`."""
    keys: set[str] = set()
    for identity in identities:
        match = re.search(r"https?://\S+", identity)
        if match:
            _add_guess_key(keys, match.group(0))
    return keys


def _settled_from_derived_path_gate(artifact: dict[str, Any]) -> set[str]:
    """Keys the rule 3 verification dropped, kept bounded in the artifact."""
    browser = artifact.get("browserRecovery")
    if not isinstance(browser, dict):
        return set()
    return {
        str(key).strip() for key in (browser.get("derivedPathSettled") or []) if str(key).strip()
    }


def _settled_from_rejections(rows: Iterable[Any]) -> set[str]:
    keys: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or str(row.get("reason") or "") != "probe_failed":
            continue
        if not _is_settled_status(str(row.get("error") or "")):
            continue
        candidate = row.get("candidate")
        candidate_row = candidate if isinstance(candidate, dict) else row
        _add_guess_key(keys, candidate_url(candidate_row) or candidate_url(row))
    return keys


def _settled_from_zero_jobs(rows: Iterable[Any]) -> set[str]:
    keys: set[str] = set()
    for row in rows:
        if isinstance(row, dict):
            _add_guess_key(keys, candidate_url(row))
    return keys


def _settled_from_recovery_failures(rows: Iterable[Any]) -> set[str]:
    keys: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or "recovery" not in str(row.get("stage") or ""):
            continue
        if not _is_settled_status(str(row.get("error") or "")):
            continue
        _add_guess_key(keys, str(row.get("url") or row.get("candidateUrl") or "").strip())
    return keys


def settled_guesses_from_artifact(
    artifact: dict[str, Any],
    *,
    quarantine_index: dict[str, dict[str, Any]] | None = None,
) -> SettledGuesses:
    """Collect every guessed-path answer the audit artifact and memory already hold."""
    identities = {str(key) for key in (quarantine_index or {})}
    keys: set[str] = set()
    keys |= _settled_from_rejections(artifact.get("rejectedForActivation") or [])
    keys |= _settled_from_zero_jobs(artifact.get("zeroJobCandidates") or [])
    keys |= _settled_from_recovery_failures(artifact.get("failures") or [])
    keys |= _settled_from_quarantine(identities)
    keys |= _settled_from_derived_path_gate(artifact)
    return SettledGuesses(url_keys=keys, identities=identities)


def is_settled_guess(row: dict[str, Any], settled: SettledGuesses) -> bool:
    """True when this row is a guessed path whose answer is already known."""
    url = candidate_url(row)
    if not is_guess_path(url):
        return False
    key = probe_key(url)
    if key and key in settled.url_keys:
        return True
    identity = source_identity(row)
    return bool(identity and identity in settled.identities)


def partition_static_candidates(
    rows: list[dict[str, Any]],
    *,
    settled: SettledGuesses,
) -> tuple[list[dict[str, Any]], int, int]:
    """Split static rows into kept / hosted-profile skips / settled-guess skips."""
    kept: list[dict[str, Any]] = []
    hosted_profile_skips = 0
    settled_guess_skips = 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        if hosted_profile_host(candidate_url(row)):
            hosted_profile_skips += 1
            continue
        if is_settled_guess(row, settled):
            settled_guess_skips += 1
            continue
        kept.append(row)
    return kept, hosted_profile_skips, settled_guess_skips
