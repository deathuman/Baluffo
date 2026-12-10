#!/usr/bin/env python3
"""Decide whether a candidate board would actually collect anything.

`tools/coverage_boards.py` answers *which* board a missed opening belongs to. It
cannot answer whether registering that board would collect it, and the two answers
differ sharply: a board can resolve correctly and still yield zero rows because the
listing is a JS shell, the tenant was renamed, or the adapter needs a browser.

This runs the real per-adapter fetch for each candidate and reports what came back,
so registration is driven by evidence rather than by URL shape. It reuses the probe's
retry, control and tenant-keying rules rather than reimplementing them.

Verdicts are three-way on purpose. ``collects`` and ``empty`` are answers;
``unknown`` is the absence of one, and is never folded into either -- writing it as
``empty`` would file genuinely working boards as dead and quietly reintroduce the
gap this whole effort exists to close.

Usage:
  python tools/coverage_verify.py --boards _out/coverage/boards.json \\\
      --out _out/coverage/verified.json --limit 40
  python tools/coverage_verify.py --boards ... --adapter workday --out ...
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

_TOOLS_DIR = str(Path(__file__).resolve().parent)
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

# Imported after the path setup above: this tool runs from tools/, where the repo
# root is not otherwise importable. An earlier version put the insert after the
# import and every background run died with ModuleNotFoundError on `src`.
from coverage_board_identity import registry_identities  # noqa: E402
from coverage_registration_rule import (  # noqa: E402, I001
    bucket_rows,
    bucket_total,
    totals,
)
from coverage_registry_apply import (  # noqa: E402
    load_registry_ids,
    load_registry_ids_from_db,
)

from src.jobs.adapters.ats_signature_routing import lever_api_url  # noqa: E402
from src.jobs.adapters.parsers.personio import parse_personio_feed_xml  # noqa: E402
from src.jobs.adapters.static_detail_heuristics_filter import (  # noqa: E402, I001
    _DEFAULT_DETAIL_PATH_TOKENS,
    _DEFAULT_DETAIL_QUERY_KEYS,
    is_probable_job_detail_url,
)
from src.jobs.common.greenhouse_identity import greenhouse_row_api_url  # noqa: E402
from src.jobs.game_detection import looks_like_game_job  # noqa: E402


def _load(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if not spec or not spec.loader:  # pragma: no cover - import guard
        raise SystemExit(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


probe = _load("coverage_probe", Path(__file__).resolve().parent / "coverage_probe.py")

VERDICT_COLLECTS = "collects"
VERDICT_EMPTY = "empty"
VERDICT_UNKNOWN = "unknown"

# A control board per adapter, so "the fetcher works" is proven per vendor rather
# than once. A single control on one vendor cannot tell a dead board from a broken
# fetcher, which is how a whole vendor's backlog gets filed as boards with no work.
#
# Every one of these was picked by fetching it and confirming the row count, not by
# looking plausible. The first draft of this table had three dead URLs in it, and a
# dead control silently marks every board on that adapter `unknown`.
ADAPTER_CONTROL: dict[str, str] = {
    "greenhouse": "https://boards-api.greenhouse.io/v1/boards/grover/jobs?content=true",
    "lever": "https://api.lever.co/v0/postings/animocabrands?mode=json",
    "ashby": "https://api.ashbyhq.com/posting-api/job-board/ramp",
    "smartrecruiters": (
        "https://api.smartrecruiters.com/v1/companies/SmartRecruiters/postings?limit=100"
    ),
}

# Workday is not probed over HTTP here. Its CXS endpoint is a POST to
# /wday/cxs/<tenant>/<site>/jobs and needs a certifi-anchored TLS context, because
# the OS cert store poisons chain building for *.myworkdayjobs.com. The runtime
# already implements both; asking a GET probe to judge it produces the worst
# possible answer, which it did: the GET hits a
# {"widget":"redirect","externalSpa":true} body, which is one JSON object, and the
# naive row count then reported every Workday board as `collects` with 1 row.
#
# These are therefore verified by the real runner, not reimplemented here. Reusing
# production code is also what keeps this tool honest about what the pipeline can
# actually fetch.
STRUCTURED_ADAPTERS = ("workday",)

# Adapters whose listing is an XML feed rather than a page. `count_rows` counts HTML
# anchors, so it reads every one of these as zero rows -- the same class of error as
# counting BambooHR's `/careers` shell instead of its `/careers/list` JSON.
XML_FEED_ADAPTERS = ("personio",)

# A listing page carrying at most this many anchors is treated as JS-rendered rather
# than unreadable. Calibrated against boards the runtime already collects: the raw
# HTML of careers.wbd.com/jobs has 24 anchors for 80 rendered rows, and
# activategames.bamboohr.com/careers has 1 anchor for 17 rendered rows.
_JS_RENDER_ANCHOR_CEILING = 60

# Where each adapter's board data lives, keyed by the id fields coverage_boards emits.
LIST_URL_FIELD = {
    "greenhouse": "slug",
    "lever": "account",
    "ashby": "board_url",
    "smartrecruiters": "api_url",
    "recruitee": "api_url",
    "personio": "feed_url",
    "pinpoint": "api_url",
    "bamboohr": "listing_url",
    "breezy": "board_url",
    "jazzhr": "board_url",
    "teamtailor": "listing_url",
    "workable": "account",
    "workday": "listing_url",
    "static": "listing_url",
}


def list_url_for(candidate: Mapping[str, Any]) -> str:
    """The endpoint the runtime would read for this board, built from the emitted row.

    Deliberately derived from the candidate's own fields rather than the original
    job URL: if the row the registry would hold cannot be turned into a fetch
    target, that row would collect nothing and must not be proposed.
    """
    adapter = str(candidate.get("adapter") or "")
    field = LIST_URL_FIELD.get(adapter)
    if not field:
        return ""
    if adapter == "greenhouse":
        slug = candidate.get("slug") or ""
        return greenhouse_row_api_url(slug, candidate) if slug else ""
    if adapter == "bamboohr":
        # The runtime falls back to `/careers/list` when the `/careers` page is a JS
        # shell, and the shell is what a GET sees. Verifying the shell would file a
        # working board as JS-rendered when the API can answer directly.
        return str(candidate.get("api_url") or candidate.get("listing_url") or "")
    if adapter == "lever":
        # A row that already carries its API URL keeps it: an EU board lives on
        # api.eu.lever.co, and the global host answers 404 for the same account.
        api_url = str(candidate.get("api_url") or "")
        if api_url:
            return api_url
        account = candidate.get("account") or ""
        if not account:
            return ""
        host = urlparse(str(candidate.get("board_url") or candidate.get("listing_url") or ""))
        return lever_api_url(host.hostname or "", str(account))
    if adapter == "ashby":
        url = str(candidate.get("board_url") or "")
        tenant = url.rstrip("/").rsplit("/", 1)[-1] if url else ""
        return f"https://api.ashbyhq.com/posting-api/job-board/{tenant}" if tenant else ""
    if adapter == "workable":
        # Workable's widget endpoint, not ``/api/v1/accounts/<a>/jobs``, which answers
        # HTTP 400. Verified against the runtime's own JsonFeedSpec url_template:
        # keywords-intl1 returns 282 jobs and sideinc 378 where the other path returns
        # nothing at all -- 29 boards and 440 openings read as unreadable purely because
        # this tool guessed the wrong URL.
        account = candidate.get("account") or ""
        return (
            f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true"
            if account
            else ""
        )
    return str(candidate.get(field) or "")


def count_html_rows(html: str) -> tuple[int | None, int]:
    """Job rows in an HTML listing, plus the anchor count that was examined.

    Needed because most of the candidate boards are HTML, not JSON: of the 712
    verified, every board on a JSON API adapter collected (greenhouse 46, ashby 40,
    lever 22, workday 17, smartrecruiters 17, recruitee 3) and all 567 unknowns were
    HTML or XML boards -- static 432, bamboohr 47, workable 29, personio 21, breezy
    15, teamtailor 13, jazzhr 8 -- that a JSON-only counter could not read.

    Detection delegates to the runtime's own ``is_probable_job_detail_url`` with the
    runtime's own default tokens, for the same reason the Workday verdict uses
    production code: this tool answers "would registering this board collect
    anything", and a second copy of the row rules would answer a subtly different
    question while looking authoritative. Passing empty token lists here disables
    detection entirely, which is what the first version did and why every board
    came back unreadable.

    The anchor count matters as much as the row count. Measured on boards Baluffo
    already collects, a plain GET sees 24 anchors on ``careers.wbd.com/jobs`` and 1
    on ``activategames.bamboohr.com/careers`` -- against 80 and 17 rows the runtime
    gets via its browser path. So "no rows, very few anchors" means the listing is
    JS-rendered, which is a fact about the board rather than an unreadable page, and
    it is reported as such instead of being guessed either way.
    """
    anchors = re.findall(r"""<a\b[^>]*?href=["']([^"']+)["']""", html, re.I)
    seen: set[str] = set()
    for href in anchors:
        url = href.strip()
        if not url or url.startswith(("#", "javascript:", "mailto:", "tel:")):
            continue
        try:
            if is_probable_job_detail_url(
                url,
                {},
                default_path_tokens=list(_DEFAULT_DETAIL_PATH_TOKENS),
                default_query_keys=list(_DEFAULT_DETAIL_QUERY_KEYS),
            ):
                seen.add(url)
        except Exception:
            continue
    jsonld = _jsonld_postings(html)
    if jsonld is not None:
        return max(len(seen), jsonld), len(anchors)
    return (len(seen) or None), len(anchors)


def _jsonld_postings(html: str) -> int | None:
    """JobPosting entries in JSON-LD, or None when the page declares none."""
    total = 0
    found = False
    for block in re.findall(
        r"""<script[^>]+type=["']application/ld\+json["'][^>]*>(.*?)</script>""",
        html,
        re.I | re.S,
    ):
        try:
            data = json.loads(block.strip())
        except Exception:
            continue
        for node in data if isinstance(data, list) else [data]:
            if not isinstance(node, dict):
                continue
            kind = node.get("@type")
            kinds = kind if isinstance(kind, list) else [kind]
            if any(str(k).lower() == "jobposting" for k in kinds):
                found = True
                total += 1
            graph = node.get("@graph")
            if isinstance(graph, list):
                for child in graph:
                    ctype = child.get("@type") if isinstance(child, dict) else None
                    ctypes = ctype if isinstance(ctype, list) else [ctype]
                    if any(str(k).lower() == "jobposting" for k in ctypes):
                        found = True
                        total += 1
    return total if found else None


def count_rows(payload: str) -> tuple[int | None, int]:
    """``(rows, anchor_count)`` for a vendor payload.

    JSON shapes are counted directly; anything else is treated as HTML/XML. The
    anchor count is 0 for JSON responses.
    """
    try:
        data = json.loads(payload)
    except Exception:
        return count_html_rows(payload)
    rows = _row_count(data)
    if rows is not None:
        return rows, 0
    return count_html_rows(payload)


# Payload keys that actually hold listing rows. Anything outside this set is
# envelope, not data.
#
# ``result`` is BambooHR's singular key, alongside ``meta.totalCount``. It was missing
# here while present in the discovery probe, which is why this tool reported
# ``/careers/list`` as an unrecognised shape while the same payload was readable by
# the probe -- two counters for one vendor is exactly the divergence this file's
# docstring warns about.
_ROW_KEYS = ("jobs", "postings", "results", "offers", "items", "content", "jobPostings", "result")


def _row_count(data: Any) -> int:
    """Rows in a vendor payload, or None when the shape is not recognised.

    Returning None rather than a guess is the whole point. The first version fell
    back to "any non-empty dict is one row", which turned Workday's SPA redirect
    stub -- {"widget":"redirect","externalSpa":true} -- into `collects, 1 row` for
    every Workday board on the list. An unrecognised shape is unknown, not one row.
    """
    if isinstance(data, list):
        return len(data)
    if not isinstance(data, dict):
        return None
    for key in _ROW_KEYS:
        value = data.get(key)
        if isinstance(value, list):
            return len(value)
    # BambooHR reports its own total alongside the rows: {"meta": {"totalCount": N}}.
    meta = data.get("meta")
    if isinstance(meta, dict) and isinstance(meta.get("totalCount"), int):
        return int(meta["totalCount"])
    # Workday's CXS returns {"total": N, "jobPostings": [...]}, which the loop above
    # catches. A dict with a numeric total and no list is still a listing envelope.
    if isinstance(data.get("total"), int):
        return int(data["total"])
    # An empty envelope is a real answer: the endpoint replied with a valid, empty
    # listing. A *non-empty* dict with no recognised keys is not -- that is the
    # redirect stub case, and guessing there is what invented coverage.
    return 0 if not data else None


def _listing_rows(data: Any) -> list[Any] | None:
    """The row list of a recognised listing payload, or ``None``.

    Same recognition rule as ``_row_count`` -- the first key in ``_ROW_KEYS``
    that holds a list -- so the game-role count and the row count can never
    disagree about which list is the listing. Envelopes that report a total
    without carrying rows (BambooHR's ``meta.totalCount``) return ``None``:
    their titles are not readable from the payload, and that is an answer.
    """
    if isinstance(data, list):
        return data
    if not isinstance(data, dict):
        return None
    for key in _ROW_KEYS:
        value = data.get(key)
        if isinstance(value, list):
            return value
    return None


def game_role_rows(payload: Any) -> int | None:
    """Rows in a listing whose title the pipeline would keep, or ``None``.

    The listing-basis half of the role gate: the audit tags GJI records by
    title, but the titles a board actually serves are the ground truth, and
    the two bases differ (GJI is a snapshot that goes stale). This runs the
    same production row filter on the fetched rows, so a board's own
    ``gameRoles`` is measured, not inferred from the catalogue.

    ``None`` -- never a guess -- when the payload is not a recognised JSON
    listing: HTML and XML boards carry no generic title field a GET can read,
    which is exactly the population whose rows cannot be enumerated here.
    An empty listing is a real ``0``, not an unknown: the endpoint answered.

    The predicate is the production filter's canonical call shape --
    title, company and tags, as the JSON-feed parsers invoke it -- so the
    count matches what a filtering parser would keep. Note what this
    measures against: the greenhouse and HTML-board parsers do not apply
    the filter at all, so ``rows`` and ``gameRoles`` differ there by
    design, and both are reported so the gap is visible rather than
    silently absorbed into the feed.
    """
    if isinstance(payload, (str, bytes)):
        try:
            data = json.loads(payload)
        except Exception:
            return None
    else:
        data = payload
    rows = _listing_rows(data)
    if rows is None:
        return None
    return sum(
        1
        for row in rows
        if isinstance(row, Mapping)
        and looks_like_game_job(
            row.get("title") or row.get("name"),
            row.get("company") or row.get("company_name"),
            _row_tags(row),
        )
    )


def _row_tags(row: Mapping[str, Any]) -> str:
    """A row's tags as one string, the way the parsers build ``tags_text``."""
    tags = row.get("tags")
    if isinstance(tags, list):
        return " ".join(str(tag) for tag in tags)
    return str(tags) if tags is not None else ""


def verify_structured_candidate(
    candidate: Mapping[str, Any], *, timeout: float = 40.0
) -> dict[str, Any]:
    """Verify a board through the real production runner.

    Workday's fetch is a POST to a CXS endpoint behind a certifi-anchored TLS
    context, because the OS cert store poisons chain building for
    *.myworkdayjobs.com. A GET probe cannot see it, and when it guessed it reported
    every Workday board as collecting.

    Rather than reimplement that -- which would be a second, silently divergent
    copy of the rule -- this calls the runtime's own helper for the page payload and
    only falls back to `unknown` if it is unavailable. The measurement question is
    "would registering this board collect anything", and the production path is the
    only thing that answers it.
    """
    adapter = str(candidate.get("adapter") or "")
    board_id = str(candidate.get("id") or "")
    base = {
        "id": board_id,
        "adapter": adapter,
        "status": 0,
        "rows": 0,
        "url": str(candidate.get("listing_url") or ""),
    }
    try:
        from src.jobs.adapters import provider_structured_listing as psl
    except Exception as exc:  # pragma: no cover - import guard
        return {
            **base,
            "verdict": VERDICT_UNKNOWN,
            "reason": f"production structured adapter unavailable: {type(exc).__name__}",
        }

    fetch = getattr(psl, "_fetch_workday_cxs_page", None)
    config = getattr(psl, "_workday_cxs_config", None)
    if not callable(fetch) or not callable(config):  # pragma: no cover - shape guard
        return {**base, "verdict": VERDICT_UNKNOWN, "reason": "structured adapter shape changed"}

    endpoint, _site, _query = config(base["url"])
    if not endpoint:
        return {**base, "verdict": VERDICT_UNKNOWN, "reason": "no CXS endpoint for this board"}
    try:
        payload = fetch(
            endpoint=endpoint,
            payload={"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": ""},
            timeout_s=int(timeout),
            retries=2,
            backoff_s=1.0,
        )
    except Exception as exc:
        # An unreachable board is unknown, never empty: "empty" is a claim that the
        # board has no openings, and a failed fetch is not evidence of that.
        return {
            **base,
            "verdict": VERDICT_UNKNOWN,
            "reason": f"CXS fetch failed: {type(exc).__name__}",
        }

    rows = _row_count(payload)
    if not rows:
        return {**base, "verdict": VERDICT_UNKNOWN, "reason": "CXS returned no listing envelope"}
    verdict = VERDICT_COLLECTS if rows else VERDICT_EMPTY
    return {
        **base,
        "verdict": verdict,
        "reason": f"CXS reports {rows} openings",
        "rows": rows,
        "gameRoles": game_role_rows(payload),
    }


# SmartRecruiters answers `200 []` for any company id, real or invented. An empty
# posting list therefore proves nothing about the tenant; only a company lookup does.
_SR_COMPANY_RE = re.compile(r"v1/companies/([^/?#]+)", re.IGNORECASE)


def smartrecruiters_company_id(candidate: Mapping[str, Any]) -> str:
    company_id = str(candidate.get("company_id") or "").strip()
    if company_id:
        return company_id
    for key in ("api_url", "board_url", "listing_url"):
        match = _SR_COMPANY_RE.search(str(candidate.get(key) or ""))
        if match:
            return match.group(1).strip("/")
    return ""


def smartrecruiters_tenant_status(company_id: str, *, timeout: float = 40.0) -> bool | None:
    """Whether the company id exists: True, False, or None when it cannot be told.

    A 401/403/timeout is not proof of a missing tenant, so it stays unknown rather
    than being folded into either answer.
    """
    if not company_id:
        return False
    status, _payload = probe.http_get(
        f"https://api.smartrecruiters.com/v1/companies/{company_id}", timeout=timeout
    )
    if status == 200:
        return True
    if status in (404, 410):
        return False
    return None


def _verify_candidate(candidate: Mapping[str, Any], *, timeout: float = 40.0) -> dict[str, Any]:
    """Fetch one candidate board and record what came back."""
    adapter = str(candidate.get("adapter") or "")
    if adapter in STRUCTURED_ADAPTERS:
        return verify_structured_candidate(candidate, timeout=timeout)
    url = list_url_for(candidate)
    if not url:
        return {
            "id": candidate.get("id"),
            "adapter": adapter,
            "verdict": VERDICT_UNKNOWN,
            "reason": "no list endpoint could be derived from the registry row",
            "status": 0,
            "rows": 0,
        }
    status, payload = probe.http_get(url, timeout=timeout)
    if status != 200:
        return {
            "id": candidate.get("id"),
            "adapter": adapter,
            "verdict": VERDICT_UNKNOWN,
            "reason": f"list endpoint returned HTTP {status}",
            "status": status,
            "rows": 0,
            "anchors": 0,
        }
    if adapter in XML_FEED_ADAPTERS:
        # Personio publishes an XML feed, and count_rows is an HTML counter: it finds no
        # anchors in `<position-list>` and every one of the 21 boards read as zero rows.
        # Delegating to the runtime's own parser is the same rule the Workday branch
        # follows -- the tool should report what the pipeline can actually fetch.
        try:
            feed_rows = len(parse_personio_feed_xml(payload))
        except Exception as exc:
            return {
                "id": candidate.get("id"),
                "adapter": adapter,
                "verdict": VERDICT_UNKNOWN,
                "reason": f"feed would not parse: {type(exc).__name__}",
                "status": status,
                "rows": 0,
                "anchors": 0,
                "url": url,
            }
        return {
            "id": candidate.get("id"),
            "adapter": adapter,
            "verdict": VERDICT_COLLECTS if feed_rows else VERDICT_EMPTY,
            "reason": (
                f"feed reports {feed_rows} openings"
                if feed_rows
                # A parsed feed with no rows is a real answer, and a different one from an
                # unreachable board: the feed parsed and every posting in it failed the
                # game-job test. Seven of the 21 look empty here while the catalogue counts
                # openings on them -- marketing roles at game studios, which Baluffo
                # correctly does not collect. The wording keeps the two apart.
                else "feed parsed and yielded no game openings"
            ),
            "status": status,
            "rows": feed_rows,
            "anchors": 0,
            "url": url,
        }
    rows, anchors = count_rows(payload)
    if rows:
        verdict, reason = VERDICT_COLLECTS, f"list endpoint returned {rows} rows"
    elif rows == 0:
        verdict, reason = VERDICT_EMPTY, "list endpoint answered with an empty body"
    elif anchors and anchors <= _JS_RENDER_ANCHOR_CEILING:
        # A real board, behind a listing that only renders in a browser. Measured on
        # boards the runtime already collects: a plain GET sees 24 anchors on
        # careers.wbd.com/jobs and 1 on activategames.bamboohr.com/careers, against
        # 80 and 17 rows the runtime gets via its browser path. So this is a fact
        # about the board, not an unreadable page -- but a GET still cannot prove the
        # board yields rows, so the verdict stays undecided rather than guessed.
        verdict, reason = (
            VERDICT_UNKNOWN,
            f"listing is JS-rendered: {anchors} anchor(s) in the raw HTML, no job rows",
        )
    else:
        verdict, reason = (
            VERDICT_UNKNOWN,
            f"list endpoint returned {len(payload)} bytes in an unrecognised shape",
        )
    tenant_proof = ""
    if adapter == "smartrecruiters" and verdict == VERDICT_EMPTY:
        company_id = smartrecruiters_company_id(candidate)
        tenant_status = smartrecruiters_tenant_status(company_id, timeout=timeout)
        # Only a confirmed tenant keeps `empty`. A missing tenant and an unreadable
        # lookup are both "not proved": the API answers 200 [] for any id, so an empty
        # list is evidence of nothing on its own.
        if tenant_status is not True:
            verdict = VERDICT_UNKNOWN
            if tenant_status is False:
                reason = (
                    f"tenant {company_id or '(none)'} does not exist; SmartRecruiters answers "
                    "200 [] for any company id, so an empty list proves nothing"
                )
            else:
                reason = (
                    f"tenant {company_id or '(none)'} could not be confirmed "
                    "(company lookup unreadable); an empty list proves nothing"
                )
        else:
            tenant_proof = "company-endpoint"
    return {
        "id": candidate.get("id"),
        "adapter": adapter,
        "verdict": verdict,
        "reason": reason,
        "status": status,
        "rows": rows or 0,
        "anchors": anchors,
        "url": url,
        "tenantProof": tenant_proof,
        "gameRoles": game_role_rows(payload),
    }


# Adapters whose empty answer is about a named tenant. An HTML board that returns `{}`
# names nobody: `{}` is a valid empty listing for a JSON feed factory, not for a page.
TENANT_KEYED_ENDPOINT_ADAPTERS = frozenset(
    {
        "lever",
        "workable",
        "bamboohr",
        "smartrecruiters",
        "greenhouse",
        "ashby",
        "recruitee",
        "personio",
        "pinpoint",
        "breezy",
        "jazzhr",
        "workday",
    }
)


def tenant_proof_for(result: Mapping[str, Any]) -> str:
    """What proves this board's tenant: rows, a tenant-keyed empty answer, or nothing."""
    verdict = str(result.get("verdict") or "")
    if verdict == VERDICT_COLLECTS:
        return "board-endpoint"
    adapter = str(result.get("adapter") or "")
    if verdict == VERDICT_EMPTY and adapter in TENANT_KEYED_ENDPOINT_ADAPTERS:
        return "board-endpoint-empty"
    return ""


def verify_candidate(candidate: Mapping[str, Any], *, timeout: float = 40.0) -> dict[str, Any]:
    """`_verify_candidate`, with the tenant-proof field filled in one place."""
    result = _verify_candidate(candidate, timeout=timeout)
    if not result.get("tenantProof"):
        result["tenantProof"] = tenant_proof_for(result)
    return result


def run_adapter_controls(*, timeout: float = 40.0) -> dict[str, dict[str, Any]]:
    """Prove each adapter's fetcher works before trusting its empty verdicts.

    Without this, a vendor whose API changed shape is indistinguishable from a
    vendor of dead boards, and the fix (writing an adapter) never gets made.
    """
    out: dict[str, dict[str, Any]] = {}
    for adapter, url in ADAPTER_CONTROL.items():
        status, payload = probe.http_get(url, timeout=timeout)
        rows = count_rows(payload) if status == 200 else None
        out[adapter] = {
            "ok": status == 200 and bool(rows),
            "status": status,
            "rows": rows or 0,
            "url": url,
            "detail": f"control {url} -> HTTP {status}, {rows if rows is not None else 'unparsed'} rows",
        }
    return out


def verify_candidates(
    candidates: Sequence[Mapping[str, Any]],
    *,
    timeout: float = 40.0,
    controls: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Verify each candidate, downgrading verdicts when that adapter's control failed.

    A board whose adapter control is broken gets ``unknown``, not ``empty``: the
    fetch never proved anything about the board.
    """
    results: list[dict[str, Any]] = []
    for candidate in candidates:
        adapter = str(candidate.get("adapter") or "")
        control = (controls or {}).get(adapter)
        if control is not None and not control.get("ok"):
            results.append(
                {
                    "id": candidate.get("id"),
                    "adapter": adapter,
                    "verdict": VERDICT_UNKNOWN,
                    "reason": f"adapter control failed ({control.get('detail')}), so this proves nothing",
                    "status": 0,
                    "rows": 0,
                    "tenantProof": "",
                }
            )
            continue
        results.append(verify_candidate(candidate, timeout=timeout))
    return results


def summarise(
    results: Sequence[Mapping[str, Any]],
    candidates: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Verdict counts, and the openings each verdict stands to recover.

    Openings, not boards, is the number that matters: one board with 176 openings and
    one with a single opening are not comparable units of value.
    """
    missing_by_id = {str(c.get("id")): int(c.get("missingCount") or 0) for c in (candidates or [])}
    by_verdict: dict[str, int] = {}
    rows_by_verdict: dict[str, int] = {}
    openings_by_verdict: dict[str, int] = {}
    for row in results:
        verdict = str(row.get("verdict"))
        by_verdict[verdict] = by_verdict.get(verdict, 0) + 1
        rows_by_verdict[verdict] = rows_by_verdict.get(verdict, 0) + int(row.get("rows") or 0)
        openings_by_verdict[verdict] = openings_by_verdict.get(verdict, 0) + missing_by_id.get(
            str(row.get("id")), 0
        )
    return {
        "boards": len(results),
        "byVerdict": by_verdict,
        "rowsByVerdict": rows_by_verdict,
        "openingsByVerdict": openings_by_verdict,
    }


def render(results: Sequence[Mapping[str, Any]], *, limit: int = 40) -> str:
    lines = [
        f"boards verified: {len(results)}",
        f"  collects : {sum(1 for r in results if r.get('verdict') == VERDICT_COLLECTS)}",
        f"  empty    : {sum(1 for r in results if r.get('verdict') == VERDICT_EMPTY)}",
        f"  unknown  : {sum(1 for r in results if r.get('verdict') == VERDICT_UNKNOWN)}",
        "",
        f"{'verdict':<10} {'rows':>7} {'adapter':<16} id",
        "-" * 108,
    ]
    for row in results[:limit]:
        lines.append(
            f"{str(row.get('verdict')):<10} {row.get('rows', 0):>7} "
            f"{str(row.get('adapter')):<16} {str(row.get('id'))[:58]}"
        )
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--boards", required=True, type=Path, help="boards.json from coverage_boards"
    )
    parser.add_argument("--out", type=Path, help="where to write verified.json")
    parser.add_argument("--adapter", help="only verify this adapter")
    parser.add_argument("--verdict", help="only keep this verdict")
    parser.add_argument("--limit", type=int, help="verify at most this many boards")
    parser.add_argument(
        "--registry-db",
        type=Path,
        help=(
            "SQLite registry authority; its rows are deduped out of the register bucket so "
            "this artifact agrees with coverage_register --apply"
        ),
    )
    parser.add_argument(
        "--registry",
        type=Path,
        help="registry JSON export, for dedupe when the database is not available",
    )
    parser.add_argument("--timeout", type=float, default=40.0)
    parser.add_argument("--show", type=int, default=40)
    args = parser.parse_args(argv)

    payload = json.loads(args.boards.read_text(encoding="utf-8"))
    candidates = [
        c for c in (payload.get("candidates") or []) if c.get("status") == "new_candidate"
    ]
    if args.adapter:
        candidates = [c for c in candidates if str(c.get("adapter")) == args.adapter]
    candidates.sort(key=lambda c: -int(c.get("missingCount") or 0))
    if args.limit:
        candidates = candidates[: args.limit]

    controls = run_adapter_controls(timeout=args.timeout)
    broken = sorted(name for name, control in controls.items() if not control["ok"])
    if broken:
        print(
            f"adapter controls failed: {', '.join(broken)} -- their boards report 'unknown', not 'empty'"
        )

    all_results = verify_candidates(candidates, timeout=args.timeout, controls=controls)
    results = all_results
    if args.verdict:
        results = [r for r in results if r.get("verdict") == args.verdict]

    # The board list also holds the rows that had no provider route. They belong in the
    # report: an artifact with 20 rows and no no-route bucket hides a third of the plan.
    no_route = [r for r in (payload.get("no_route") or []) if isinstance(r, Mapping)]
    # Dedupe against the same registry the write will use. Without a registry source the
    # bucket counts every tenant-proved board as new, which disagrees with
    # `coverage_register --apply` the moment one of them is already registered.
    known: set[tuple[str, str, str]] = set()
    if args.registry_db or args.registry:
        known = registry_identities(
            load_registry_ids(args.registry) | load_registry_ids_from_db(args.registry_db)
        )
        if not known:
            print(
                "WARNING: dedupe is inert: the registry source is missing or empty, so "
                "every tenant-proved board counts as new"
            )
    buckets = bucket_rows(candidates, all_results, no_route=no_route, known_identities=known)
    bucket_totals = totals(buckets)
    partial = bool(args.adapter or args.limit)
    out = {
        "controls": controls,
        "results": results,
        "no_route": no_route,
        "buckets": buckets,
        "totals": bucket_totals,
        "totalRows": bucket_total(buckets),
        "partial": partial,
        "inputRows": len(payload.get("candidates") or []),
        "summary": summarise(results, candidates),
    }
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
        print(
            "buckets: "
            + ", ".join(f"{name} {count}" for name, count in bucket_totals.items())
            + f"; total rows {bucket_total(buckets)}"
            + (f" (partial: {len(candidates)} of {out['inputRows']} input rows)" if partial else "")
        )
    print(render(results, limit=args.show))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
