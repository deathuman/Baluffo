from __future__ import annotations

from collections.abc import Callable
from typing import Any
from urllib.parse import ParseResult, urlparse

from src.ashby_board_urls import ashby_posting_api_url
from src.dover_board_urls import DOVER_HOST, dover_board_slug, dover_slug_api_url
from src.jobs.common.greenhouse_identity import (
    GREENHOUSE_BOARD_HOSTS,
    GREENHOUSE_ENDPOINT_HOSTS,
    greenhouse_board_api_url,
)
from src.lever_board_urls import lever_api_url, lever_board_url
from src.url_hosts import (
    host_matches_domain,
    host_matches_normalized_domain,
    host_matches_normalized_pattern,
    normalized_host,
)

from .scoring import careers_keyword_count, clean_token, studio_domain_match

DOVER_BOARD_ORIGIN = f"https://{DOVER_HOST}"

PROVIDER_DISPLAY_NAMES = {
    "ashby": "Ashby",
    "bamboohr": "BambooHR",
    "breezy": "Breezy",
    "dover": "Dover",
    "greenhouse": "Greenhouse",
    "jazzhr": "JazzHR",
    "lever": "Lever",
    "oracle_hcm": "Oracle HCM",
    "personio": "Personio",
    "pinpoint": "Pinpoint",
    "recruitee": "Recruitee",
    "smartrecruiters": "SmartRecruiters",
    "teamtailor": "Teamtailor",
    "workable": "Workable",
    "workday": "Workday",
}

_HOST_DOMAIN_PATTERNS = (
    # `job-boards.<region>greenhouse.io` is not a subdomain of `boards.greenhouse.io`,
    # so each board host is a pattern of its own.
    ("greenhouse", (*sorted(GREENHOUSE_BOARD_HOSTS), *GREENHOUSE_ENDPOINT_HOSTS)),
    ("ashby", ("jobs.ashbyhq.com",)),
    ("bamboohr", ("bamboohr.com", ".bamboohr.com")),
    ("breezy", (".breezy.hr",)),
    ("jazzhr", (".applytojob.com",)),
    ("recruitee", (".recruitee.com",)),
    ("pinpoint", (".pinpointhq.com",)),
    ("workable", ("apply.workable.com", ".workable.com")),
    ("teamtailor", (".teamtailor.com",)),
    ("dover", ("app.dover.com",)),
    ("personio", (".jobs.personio.de",)),
    ("workday", (".myworkdayjobs.com",)),
)

# The same table with each pattern normalized once at import: `infer_provider_adapter` runs on every
# embedded link of every page (629,560 admissions on one recorded phase, twelve rows holding
# eighteen patterns in all), and normalizing the host per pattern made `normalized_host` the hottest
# leaf. The walk now normalizes the host once per admission and compares text: on that recorded
# population it falls 6.00 -> 2.72 s, against the 0.79 s the memo saved
# (`_out/perf-runs/discovery/host-hoist-20261028/`).
_NORMALIZED_HOST_DOMAIN_PATTERNS = tuple(
    (adapter, tuple(normalized_host(pattern) for pattern in patterns))
    for adapter, patterns in _HOST_DOMAIN_PATTERNS
)


def _is_oraclecloud_host(host_text: str) -> bool:
    return host_matches_normalized_domain(host_text, "oraclecloud.com")


def _is_oracle_hcm_candidate_path(path: str) -> bool:
    tokens = [piece.lower() for piece in _path_tokens(path)]
    if "hcmui" not in tokens or "candidateexperience" not in tokens:
        return False
    if "sites" not in tokens or not tokens:
        return False
    return tokens[-1] == "jobs"


# ATS HTML content signatures used by infer_provider_adapter() fallback.
# Mirrors _ATS_HTML_SIGNATURES in web_search_candidates.py:
# only adapters whose builders are runtime-flexible or safely return None.
_ATS_HTML_FALLBACK: list[tuple[str, str]] = [
    ("bamboohr", "bamboohr"),
    ("teamtailor", "teamtailor"),
    ("workday", "myworkdayjobs"),
    ("workday", "workday"),
    ("smartrecruiters", "smartrecruiters"),
]


def _html_matches_any_provider(html: str) -> str | None:
    html_lower = html.lower()
    for adapter, signature in _ATS_HTML_FALLBACK:
        if signature in html_lower:
            return adapter
    return None


def infer_provider_adapter(host: str, path: str, html: str | None = None) -> str | None:
    host_text = normalized_host(host)
    if _is_oraclecloud_host(host_text) and _is_oracle_hcm_candidate_path(path):
        return "oracle_hcm"
    for adapter, patterns in _NORMALIZED_HOST_DOMAIN_PATTERNS:
        if any(host_matches_normalized_pattern(host_text, pattern) for pattern in patterns):
            return adapter
    if (host == "api.lever.co" and "/v0/postings/" in path) or (
        host_matches_normalized_domain(host_text, "lever.co") and host != "api.lever.co"
    ):
        return "lever"
    if (host == "api.smartrecruiters.com" and "/companies/" in path) or (
        host == "jobs.smartrecruiters.com"
    ):
        return "smartrecruiters"
    if html:
        return _html_matches_any_provider(html)
    return None


def provider_candidate_base(
    *,
    studio: str,
    adapter: str,
    nl_priority: bool,
    discovery_method: str,
    url: str,
    evidence_types: list[str],
    evidence_source: str,
    evidence_score: int,
) -> dict[str, Any]:
    return {
        "name": f"{studio} ({PROVIDER_DISPLAY_NAMES[adapter]})",
        "studio": studio,
        "adapter": adapter,
        "nlPriority": nl_priority,
        "discoveryMethod": discovery_method,
        "discoveryStage": "web_provider",
        "careersUrl": url,
        "evidenceScore": evidence_score,
        "evidenceTypes": evidence_types,
        "evidenceSource": evidence_source,
    }


def _path_tokens(path: str) -> list[str]:
    return [piece for piece in path.split("/") if piece]


def _greenhouse_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    # An API URL names the board after `/boards/`; a board page names it first.
    slug = (
        clean_token(path.split("/boards/", 1)[1].split("/", 1)[0])
        if "/boards/" in path
        else clean_token((_path_tokens(path) or [""])[0])
    )
    if not slug:
        return None
    return {
        **base,
        "slug": slug,
        "api_url": greenhouse_board_api_url(slug, host),
    }


def _lever_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    # Both deployments share `/v0/postings/<account>`; only the host differs. Read the
    # account from the path, then let the leaf pick the deployment the board is on.
    account = (
        clean_token(path.split("/v0/postings/", 1)[1].split("/", 1)[0])
        if "/v0/postings/" in path
        else clean_token((_path_tokens(path) or [""])[0])
    )
    if not account:
        return None
    return {
        **base,
        "account": account,
        "api_url": lever_api_url(host, account),
        "board_url": lever_board_url(host, account),
    }


def _smartrecruiters_company_id(host: str, path: str) -> str:
    if host == "api.smartrecruiters.com" and "/companies/" in path:
        pieces = _path_tokens(path)
        if "companies" in pieces:
            idx = pieces.index("companies")
            if idx + 1 < len(pieces):
                return pieces[idx + 1].strip()
    if host == "jobs.smartrecruiters.com":
        return (_path_tokens(path) or [""])[0].strip()
    return ""


def _smartrecruiters_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    company_id = _smartrecruiters_company_id(host, path)
    if not company_id:
        return None
    return {
        **base,
        "company_id": company_id,
        "api_url": f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings",
    }


def _workable_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    if (
        host != "workable.com"
        and host != "apply.workable.com"
        and host_matches_domain(host, "workable.com")
    ):
        account = host.split(".workable.com", 1)[0].strip().lower()
    else:
        # apply.workable.com/<account> is the board; a trailing /llms.txt is a
        # machine-readable hint, not the account name. The widget API puts the
        # account after /accounts/, while ordinary board URLs put it first.
        tokens = _path_tokens(path)
        if "accounts" in tokens:
            idx = tokens.index("accounts")
            account = (tokens[idx + 1] if idx + 1 < len(tokens) else "").strip().lower()
        else:
            account = (tokens[0] if tokens else "").strip().lower()
    if not account:
        return None
    return {
        **base,
        "account": account,
        "api_url": f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true",
    }


def _subdomain_candidate(
    base: dict[str, Any],
    host: str,
    *,
    domain: str,
    api_url: str,
) -> dict[str, Any] | None:
    """Split ``host`` on ``domain`` into a subdomain-keyed candidate."""
    subdomain = host.split(f".{domain}", 1)[0]
    if not subdomain:
        return None
    return {
        **base,
        "subdomain": subdomain,
        "api_url": api_url,
    }


def _recruitee_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    _path: str,
    _studio: str,
) -> dict[str, Any] | None:
    return _subdomain_candidate(
        base, host, domain="recruitee.com", api_url=f"https://{host}/api/offers/"
    )


def _pinpoint_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    _path: str,
    _studio: str,
) -> dict[str, Any] | None:
    return _subdomain_candidate(
        base, host, domain="pinpointhq.com", api_url=f"https://{host}/postings.json"
    )


# Teamtailor custom domains measured on the 2026-12-09 repoint set. A custom domain
# names neither its vendor nor its tenant in the URL: the page carries the Teamtailor
# signature, and the tenant is the board the registrations were proved against. The
# manual add is where a user names one board, so it uses this table; discovery's
# URL-shape walk does not, because a corporate domain is not a vendor host.
_TEAMTAILOR_CUSTOM_DOMAINS = {
    "careers.codewizards.io": "codewizards",
    "careers.fingersoft.com": "fingersoft",
}


def _teamtailor_custom_tenant(host: str) -> str:
    return _TEAMTAILOR_CUSTOM_DOMAINS.get(normalized_host(host).removeprefix("www."), "")


def _teamtailor_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    _path: str,
    studio: str,
) -> dict[str, Any]:
    base_url = f"{parsed.scheme}://{host}" if parsed.scheme else f"https://{host}"
    row = {
        **base,
        "listing_url": f"{base_url}/jobs",
        "base_url": base_url,
        "company": studio,
    }
    tenant = _teamtailor_custom_tenant(host)
    if tenant:
        row["tenant"] = tenant
    return row


def _ashby_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    _host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    slug = clean_token((_path_tokens(path) or [""])[0])
    if not slug:
        return None
    board_url = f"https://jobs.ashbyhq.com/{slug}"
    return {
        **base,
        "board_url": board_url,
        # The board page is client-rendered and carries no `/job/` anchors, so a
        # probe that reads the board URL counts 0 and quarantines a live board.
        # The posting API is the same data the page renders from.
        "api_url": ashby_posting_api_url(board_url),
    }


def _dover_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    _host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    """A Dover board candidate, carrying both the board URL and the API it is read from.

    The slug is the segment after ``/jobs/`` (or after ``/apply/`` in an apply link);
    ``dover_board_slug`` owns every shape so this builder and the fetch adapter cannot
    disagree about which board a URL names.
    """
    slug = dover_board_slug(f"{DOVER_BOARD_ORIGIN}{path}")
    if not slug:
        return None
    board_url = f"{DOVER_BOARD_ORIGIN}/jobs/{slug}"
    return {
        **base,
        "board_url": board_url,
        # The board page is client-rendered and carries no job anchors, so a probe
        # that reads the board URL counts 0 and quarantines a live board. The
        # slug-resolution endpoint is the first of the two requests the runtime makes.
        "api_url": dover_slug_api_url(board_url),
    }


def _bamboohr_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    path: str,
    studio: str,
) -> dict[str, Any]:
    base_url = f"{parsed.scheme}://{host}" if parsed.scheme else f"https://{host}"
    listing_path = path.rstrip("/") or "/careers"
    return {
        **base,
        "listing_url": f"{base_url}{listing_path}",
        "company": studio,
    }


def _board_url_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    *,
    domain: str,
    board_path: str,
) -> dict[str, Any] | None:
    """Build a ``board_url`` candidate for a host under ``domain``."""
    account = host.split(f".{domain}", 1)[0]
    if not account:
        return None
    scheme = parsed.scheme or "https"
    return {
        **base,
        "board_url": f"{scheme}://{host}{board_path}",
    }


def _breezy_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    _path: str,
    _studio: str,
) -> dict[str, Any] | None:
    return _board_url_candidate(base, parsed, host, domain="breezy.hr", board_path="/")


def _jazzhr_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    _path: str,
    _studio: str,
) -> dict[str, Any] | None:
    return _board_url_candidate(base, parsed, host, domain="applytojob.com", board_path="/apply")


def _oracle_hcm_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    path: str,
    _studio: str,
) -> dict[str, Any] | None:
    if not _is_oraclecloud_host(normalized_host(host)) or not _is_oracle_hcm_candidate_path(path):
        return None
    scheme = parsed.scheme or "https"
    base_url = f"{scheme}://{host}"
    site_path = path.rstrip("/")
    if not site_path:
        return None
    listing_url = parsed._replace(scheme=scheme, netloc=host, fragment="").geturl()
    return {
        **base,
        "listing_url": listing_url,
        "base_url": base_url,
        "site_path": site_path,
    }


def _personio_candidate(
    base: dict[str, Any],
    _parsed: ParseResult,
    host: str,
    _path: str,
    _studio: str,
) -> dict[str, Any] | None:
    token = host.split(".jobs.personio.de", 1)[0]
    if not token:
        return None
    return {
        **base,
        "feed_url": f"https://{token}.jobs.personio.de/xml",
    }


def _workday_candidate(
    base: dict[str, Any],
    parsed: ParseResult,
    host: str,
    path: str,
    studio: str,
) -> dict[str, Any] | None:
    if host == "myworkdayjobs.com" or not host_matches_domain(host, "myworkdayjobs.com"):
        return None
    listing_path = path.rstrip("/")
    if not listing_path:
        return None
    base_url = f"{parsed.scheme}://{host}" if parsed.scheme else f"https://{host}"
    query = f"?{parsed.query}" if parsed.query else ""
    return {
        **base,
        "listing_url": f"{base_url}{listing_path}{query}",
        "company": studio,
    }


ProviderCandidateBuilder = Callable[
    [dict[str, Any], ParseResult, str, str, str],
    dict[str, Any] | None,
]

_PROVIDER_CANDIDATE_BUILDERS: dict[str, ProviderCandidateBuilder] = {
    "ashby": _ashby_candidate,
    "bamboohr": _bamboohr_candidate,
    "breezy": _breezy_candidate,
    "dover": _dover_candidate,
    "greenhouse": _greenhouse_candidate,
    "jazzhr": _jazzhr_candidate,
    "lever": _lever_candidate,
    "oracle_hcm": _oracle_hcm_candidate,
    "personio": _personio_candidate,
    "pinpoint": _pinpoint_candidate,
    "recruitee": _recruitee_candidate,
    "smartrecruiters": _smartrecruiters_candidate,
    "teamtailor": _teamtailor_candidate,
    "workable": _workable_candidate,
    "workday": _workday_candidate,
}


def provider_candidate(
    *,
    studio: str,
    adapter: str,
    url: str,
    nl_priority: bool,
    discovery_method: str,
    evidence_types: list[str],
    evidence_source: str,
    evidence_score: int,
) -> dict[str, Any] | None:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    path = parsed.path or ""
    builder = _PROVIDER_CANDIDATE_BUILDERS.get(adapter)
    if builder is None:
        return None
    base = provider_candidate_base(
        studio=studio,
        adapter=adapter,
        nl_priority=nl_priority,
        discovery_method=discovery_method,
        url=url,
        evidence_types=evidence_types,
        evidence_source=evidence_source,
        evidence_score=evidence_score,
    )
    return builder(base, parsed, host, path, studio)


def _url_evidence_score(url: str, studio: str) -> int:
    return (
        28
        + (12 if studio_domain_match(studio, url) else 0)
        + (4 if careers_keyword_count(url) else 0)
    )


def infer_web_candidate(
    url: str,
    studio: str,
    *,
    nl_priority: bool,
    discovery_method: str = "web_search",
) -> dict[str, Any] | None:
    try:
        parsed = urlparse(url)
    except ValueError:
        return None
    adapter = infer_provider_adapter((parsed.hostname or "").lower(), parsed.path or "")
    if not adapter:
        return None
    return provider_candidate(
        studio=studio,
        adapter=adapter,
        url=url,
        nl_priority=nl_priority,
        discovery_method=discovery_method,
        evidence_types=["web_provider_url"],
        evidence_source="url",
        evidence_score=_url_evidence_score(url, studio),
    )


def infer_manual_candidate(url: str, studio: str) -> dict[str, Any] | None:
    """Infer a provider row for one URL a user adds by hand.

    This is :func:`infer_web_candidate` plus the measured Teamtailor custom domains.
    Their URL names no vendor, so the URL-shape walk would add the board as
    ``static``; the table above supplies the vendor and the tenant.
    """
    candidate = infer_web_candidate(url, studio, nl_priority=False, discovery_method="manual")
    if candidate is not None:
        return candidate
    try:
        parsed = urlparse(url)
    except ValueError:
        return None
    if not _teamtailor_custom_tenant((parsed.hostname or "").lower()):
        return None
    return provider_candidate(
        studio=studio,
        adapter="teamtailor",
        url=url,
        nl_priority=False,
        discovery_method="manual",
        evidence_types=["web_provider_url"],
        evidence_source="url",
        evidence_score=_url_evidence_score(url, studio),
    )
