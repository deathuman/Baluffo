"""Provider-specific non-job row detection and hostname-company repair.

BambooHR boards that redirect to the BambooHR marketing site and Game Jobs
listing cards that expose navigation/company text as titles both produced rows
that are not real jobs.  These predicates are shared by canonicalization,
finalization, and lifecycle drain so a fresh run removes existing bad rows
without an operator command.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.job_link_company import company_from_job_link
from src.jobs.text_utils import clean_text

__all__ = [
    "BAMBOOHR_JOB_PATH_RE",
    "GAMEJOBS_JOB_PATH_RE",
    "is_ats_hostname_company",
    "is_bamboohr_non_job_url",
    "is_bamboohr_tenant_host",
    "is_gamejobs_non_job_row",
    "is_non_job_provider_row",
    "repair_hostname_company",
]

BAMBOOHR_JOB_PATH_RE = re.compile(
    r"^/(?:careers/(?!list$)[a-z0-9][a-z0-9-]*|jobs/view(?:/[^/]+|\.php)|jobs/\d+)$"
)
GAMEJOBS_JOB_PATH_RE = re.compile(r"^/jobs/[a-z0-9][a-z0-9._-]*$")
_BAMBOOHR_NON_TENANT_HOSTS = frozenset(
    {
        "bamboohr.com",
        "www.bamboohr.com",
        "app.bamboohr.com",
        "api.bamboohr.com",
        "privacy.bamboohr.com",
        "documentation.bamboohr.com",
        "support.bamboohr.com",
        "help.bamboohr.com",
        "status.bamboohr.com",
        "resources.bamboohr.com",
    }
)
_GAMEJOBS_BAD_TITLE_PATTERNS = (
    re.compile(r"(?i)\bbased\s+in\b.*\bmakers\s+of\b"),
    re.compile(r"(?i)\b(?:game|games|gamedev)\s+(?:dev\s+)?studio$"),
    re.compile(r"(?i)\bbased\s+studio$"),
)
_GAMEJOBS_BAD_TITLES = frozenset({"game artist jobs", "post a job for free"})

_ATS_HOSTNAME_SUFFIXES = (
    "bamboohr.com",
    "breezy.hr",
    "applytojob.com",
    "recruitee.com",
    "teamtailor.com",
    "personio.de",
    "myworkdayjobs.com",
    "workday.com",
    "greenhouse.io",
    "lever.co",
    "ashbyhq.com",
    "smartrecruiters.com",
    "pinpointhq.com",
    "workable.com",
)


def is_bamboohr_tenant_host(host: str) -> bool:
    """True for a customer BambooHR subdomain, not BambooHR's own site."""
    normalized = clean_text(host).strip().lower().split(":", 1)[0]
    if not normalized or normalized in _BAMBOOHR_NON_TENANT_HOSTS:
        return False
    return normalized.endswith(".bamboohr.com")


def is_bamboohr_non_job_url(url: str) -> bool:
    """True for a BambooHR URL that is not a per-job detail page."""
    raw = clean_text(url)
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    host = (parsed.hostname or "").strip().lower()
    if host != "bamboohr.com" and not host.endswith(".bamboohr.com"):
        return False
    if not is_bamboohr_tenant_host(host):
        return True
    path = (parsed.path or "").rstrip("/").lower()
    return not bool(BAMBOOHR_JOB_PATH_RE.match(path))


def is_gamejobs_non_job_row(row: Mapping[str, Any]) -> bool:
    """True for a gamejobs.work row that is navigation, a duplicate, or a tagline."""
    raw = clean_text(row.get("jobLink"))
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    host = (parsed.hostname or "").strip().lower()
    if host not in {"gamejobs.work", "www.gamejobs.work"}:
        return False
    path = (parsed.path or "").rstrip("/").lower()
    if path in {"", "/"} or path == "/jobs/new" or path.endswith("/apply"):
        return True
    if not GAMEJOBS_JOB_PATH_RE.match(path):
        return True
    title = clean_text(row.get("title"))
    if not title:
        return False
    if title.lower() in _GAMEJOBS_BAD_TITLES:
        return True
    return any(pattern.search(title) for pattern in _GAMEJOBS_BAD_TITLE_PATTERNS)


def is_non_job_provider_row(row: Mapping[str, Any]) -> bool:
    """True when a row is a known provider/listing non-job shape."""
    return is_bamboohr_non_job_url(clean_text(row.get("jobLink"))) or is_gamejobs_non_job_row(row)


def is_ats_hostname_company(company: str) -> bool:
    """True when the company value is an ATS hostname, not a studio name."""
    raw = clean_text(company).lower()
    if not raw or " " in raw:
        return False
    if "://" in raw:
        raw = (urlparse(raw).hostname or "").lower()
    if not raw:
        return False
    return any(raw == suffix or raw.endswith(f".{suffix}") for suffix in _ATS_HOSTNAME_SUFFIXES)


def repair_hostname_company(company: str, job_link: str, fallback_company: str = "") -> str:
    """Replace an ATS hostname company with a readable studio name."""
    raw = clean_text(company)
    if not is_ats_hostname_company(raw):
        return raw
    derived = clean_text(company_from_job_link(clean_text(job_link)))
    if derived and not is_ats_hostname_company(derived):
        return derived
    fallback = clean_text(fallback_company)
    if fallback and not is_ats_hostname_company(fallback):
        return fallback
    host = raw.lower().split("/", 1)[0]
    for suffix in _ATS_HOSTNAME_SUFFIXES:
        if host == suffix:
            return raw
        if host.endswith(f".{suffix}"):
            token = host[: -(len(suffix) + 1)].rsplit(".", 1)[-1]
            humanized = token.replace("-", " ").replace("_", " ").strip().title()
            if humanized:
                return humanized
    return raw
