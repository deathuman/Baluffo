#!/usr/bin/env python3
"""Decide whether a coverage-audit miss is a live gap or a delisted listing.

``tools/coverage_audit.py`` reports that Baluffo lacks a role. It cannot say
whether that role still exists, and the two demand opposite responses: a live gap
means register the board, a delisted listing means do nothing. Guessing wrong
either wastes an afternoon or, worse, registers boards for jobs that are gone.

The evidence rule is deliberately conservative, because the obvious check is
wrong. A job's detail page usually stays fetchable long after the posting closes,
so "the detail page still resolves" proves nothing. This probes the board's
*listing* and looks for the role there:

  live           the role is present in the board's current listing
  delisted       the board answers and lists roles, but not this one
  board_dead     the board itself does not answer
  inconclusive   the probe could not decide; needs a human

Per the repo guardrail, a dead verdict is never taken from one endpoint. Each
board is probed at its root *and* at its adapter's list API where one is known,
and a known-good control runs first so a probe that is silently broken (a 403,
a WAF, a certifi-less urllib) is visible as a failed control rather than as 21 dead
boards.

The same rule answers a question this tool used to leave to a separate one: a
*registered* board whose slug disappeared while its host stayed healthy. ``--registry``
probes every enabled, active row whose adapter model names both a board page and a
per-tenant list API -- US and EU Greenhouse, Lever, Ashby, SmartRecruiters, Recruitee,
Personio, Pinpoint, BambooHR, Breezy and Workable -- and flags one only when both answer
404/410. Page-only adapters (static listings, Teamtailor, JazzHR, Workday, Dayforce) stay
out: with one endpoint there is no second opinion, and a single 404 must not condemn a
board. The control is derived per URL shape -- the adapter, split by Greenhouse data
region -- because a hardcoded control is a board that can itself be retired, and a wrong
template 404s healthy boards. A shape whose boards all fail to answer withholds its
verdicts rather than reading them as dead.

Output is written as {source_url: bool} for ``coverage_audit.py --live-probe``,
plus a richer per-job report.

Usage:
  python tools/coverage_probe.py --report _out/coverage/report.json \\
      --out _out/coverage/probe.json
  python tools/coverage_probe.py \\
      --registry data/defaults/source-registry-active.seed.json \\
      --out _out/coverage/registry-probe.json
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
_spec = importlib.util.spec_from_file_location(
    "coverage_audit", _ROOT / "tools" / "coverage_audit.py"
)
if not _spec or not _spec.loader:  # pragma: no cover - import guard
    raise SystemExit("coverage_audit.py not found next to coverage_probe.py")
_audit = importlib.util.module_from_spec(_spec)
sys.modules["coverage_audit"] = _audit
_spec.loader.exec_module(_audit)
normalize_token = _audit.normalize_token

from coverage_board_identity import (  # noqa: E402, F401, I001
    api_path_tenant,
    board_key,
    board_root,
    host_of,
)
from src.jobs.common.greenhouse_identity import (  # noqa: E402
    GREENHOUSE_BOARD_HOSTS,
    greenhouse_board_api_url,
    greenhouse_row_api_url,
)
from src.jobs.text_utils import clean_text  # noqa: E402

try:  # certifi-anchored TLS: bare urllib fails hosts the pipeline fetches fine.
    import certifi

    _SSL_CTX: ssl.SSLContext = ssl.create_default_context(cafile=certifi.where())
except Exception:  # pragma: no cover - fallback only
    _SSL_CTX = ssl.create_default_context()

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"

VERDICT_LIVE = "live"
VERDICT_DELISTED = "delisted"
VERDICT_BOARD_DEAD = "board_dead"
VERDICT_INCONCLUSIVE = "inconclusive"

# Must be a board that is definitely alive. If the control fails, every other
# verdict is untrustworthy, so the run stops rather than reporting noise.
CONTROL_URL = "https://api.ashbyhq.com/posting-api/job-board/thatgamecompany"
CONTROL_EXPECTED_TOKEN = "3dcharacterartist"


def http_get(url: str, *, timeout: float = 40.0, attempts: int = 3) -> tuple[int, str]:
    """GET with retries.

    Without this the verdicts are not reproducible: a single flaky board root made
    ``listing_ok`` toggle between runs, and on a two-role board that flipped one
    role to ``delisted`` and the other to ``inconclusive``, then swapped on the
    next run. Six of 26 verdicts were unstable across three identical runs.
    """
    last: tuple[int, str] = (0, "")
    for attempt in range(attempts):
        request = urllib.request.Request(
            url, headers={"User-Agent": USER_AGENT, "Accept": "application/json,text/html,*/*"}
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout, context=_SSL_CTX) as response:
                return int(response.status), response.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            last = (int(exc.code), "")
            # 4xx is an answer, not a glitch: retrying just wastes requests.
            if 400 <= int(exc.code) < 500:
                return last
        except Exception:
            last = (0, "")
        if attempt + 1 < attempts:
            time.sleep(1.5 * (attempt + 1))
    return last


def list_api_candidates(url: str) -> list[str]:
    """Adapter list endpoints for a job URL, where the vendor exposes one."""
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    segments = [s for s in parsed.path.split("/") if s]
    out: list[str] = []

    if host.endswith(".recruitee.com"):
        out.append(f"{parsed.scheme}://{host}/api/offers/")
    elif host in GREENHOUSE_BOARD_HOSTS and segments:
        out.append(greenhouse_board_api_url(segments[0], host))
    elif host == "jobs.lever.co" and segments:
        out.append(f"https://api.lever.co/v0/postings/{segments[0]}?mode=json")
    elif host == "jobs.ashbyhq.com" and segments:
        out.append(f"https://api.ashbyhq.com/posting-api/job-board/{segments[0]}")
    elif host == "jobs.smartrecruiters.com" and segments:
        org = re.sub(r"[^A-Za-z0-9]", "", segments[0])
        if org:
            out.append(f"https://api.smartrecruiters.com/v1/companies/{org}/postings?limit=100")
    elif host.endswith(".personio.com") or host.endswith(".personio.de"):
        out.append(f"{parsed.scheme}://{host}/xml")
    return out


def run_control() -> tuple[bool, str]:
    """Prove the probe can see a known-live board before trusting any verdict."""
    status, body = http_get(CONTROL_URL)
    ok = status == 200 and CONTROL_EXPECTED_TOKEN in normalize_token(body)
    return ok, f"control {CONTROL_URL} -> HTTP {status}"


def title_variants(title: str) -> set[str]:
    """Match on the full title and on its distinctive head.

    Boards append noise to titles ("Technical Artist (m/f/d)", "Technical Artist -
    Shaders"), so a whole-title comparison misses live roles.
    """
    full = normalize_token(title)
    variants = {full}
    head = re.split(r"[-–—|/,]", title)[0]
    if len(normalize_token(head)) >= 8:
        variants.add(normalize_token(head))
    return {v for v in variants if len(v) >= 8}


def probe_board(url: str, *, timeout: float = 40.0) -> dict[str, Any]:
    """Collect every listing view of a board and whether the board answered."""
    views: list[dict[str, Any]] = []
    root = board_root(url)
    status, body = http_get(root, timeout=timeout)
    views.append({"kind": "root", "url": root, "status": status, "len": len(body)})
    listing_text = body if status == 200 else ""
    listing_ok = status == 200 and len(normalize_token(body)) > 200

    for api in list_api_candidates(url):
        api_status, api_body = http_get(api, timeout=timeout)
        views.append({"kind": "list_api", "url": api, "status": api_status, "len": len(api_body)})
        if api_status == 200 and api_body:
            listing_text += api_body
            listing_ok = True

    detail_status, detail_body = http_get(url, timeout=timeout)
    views.append({"kind": "detail", "url": url, "status": detail_status, "len": len(detail_body)})

    return {
        "root": root,
        "views": views,
        "listing_ok": listing_ok,
        "listing_text": normalize_token(listing_text),
        "detail_status": detail_status,
        "detail_text": normalize_token(detail_body),
    }


def probe_job(job: Mapping[str, Any], board: Mapping[str, Any]) -> dict[str, Any]:
    title = str(job.get("title") or "")
    variants = title_variants(title)
    url = str(job.get("sourceUrl") or "")

    on_listing = any(v in board["listing_text"] for v in variants)
    on_detail = any(v in board["detail_text"] for v in variants)

    if on_listing:
        verdict, why = VERDICT_LIVE, "role present in the board's current listing"
    elif not board["listing_ok"]:
        # The board did not give us a listing to search, so "absent" proves nothing.
        verdict, why = VERDICT_INCONCLUSIVE, "board did not return a readable listing"
    elif on_detail:
        # Exactly the trap: detail pages outlive postings.
        verdict, why = (
            VERDICT_INCONCLUSIVE,
            (
                "role is on the detail page but absent from the listing; "
                "fetchable detail pages outlive closed postings"
            ),
        )
    else:
        verdict, why = VERDICT_DELISTED, "board lists roles but not this one"

    return {
        "sourceUrl": url,
        "title": title,
        "company": job.get("company"),
        "ats": job.get("ats"),
        "bucket": job.get("bucket"),
        "verdict": verdict,
        "reason": why,
        "onListing": on_listing,
        "onDetail": on_detail,
    }


def board_key(url: str) -> str:
    """Identity of the *board*, not the host.

    Multi-tenant ATS hosts serve unrelated companies side by side, so grouping by
    host alone silently merges them: jobs.smartrecruiters.com carries both
    CDPROJEKTRED and YggdrasilSandbox, and probing the first tenant's list API for
    the second reported the role as absent from a listing that was never fetched.
    Where a vendor exposes a per-tenant list API, that API *is* the board id.
    Otherwise the host root is right, which keeps plain career pages to one fetch.
    """
    apis = list_api_candidates(url)
    if apis:
        return apis[0]
    return board_root(url)


def group_jobs(misses: Sequence[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
    groups: dict[str, list[Mapping[str, Any]]] = {}
    for job in misses:
        url = str(job.get("sourceUrl") or "")
        if not url:
            continue
        groups.setdefault(board_key(url), []).append(job)
    return groups


def probe_report(report: Mapping[str, Any], *, timeout: float = 40.0) -> dict[str, Any]:
    control_ok, control_detail = run_control()
    if not control_ok:
        return {
            "aborted": True,
            "control": {"ok": False, "detail": control_detail},
            "note": (
                "The known-good control failed, so every board verdict below would be "
                "untrustworthy. Fix connectivity or the TLS/UA setup and re-run."
            ),
            "liveBoards": {},
            "jobs": [],
        }

    results: list[dict[str, Any]] = []
    boards: dict[str, Any] = {}
    for key, jobs in group_jobs(report.get("misses") or []).items():
        first = jobs[0]
        board = probe_board(str(first.get("sourceUrl") or ""), timeout=timeout)
        boards[key] = {"listing_ok": board["listing_ok"], "views": board["views"]}
        for job in jobs:
            results.append(probe_job(job, board))

    # Only definitive verdicts become booleans. An inconclusive probe is omitted
    # rather than written as False, because coverage_audit reads False as
    # "role_not_on_board" and would then report an undecided role as delisted.
    live_boards = {
        row["sourceUrl"]: row["verdict"] == VERDICT_LIVE
        for row in results
        if row["verdict"] in {VERDICT_LIVE, VERDICT_DELISTED}
    }
    counts: dict[str, int] = {}
    for row in results:
        counts[row["verdict"]] = counts.get(row["verdict"], 0) + 1
    return {
        "aborted": False,
        "control": {"ok": True, "detail": control_detail},
        "verdictCounts": counts,
        "boards": boards,
        "jobs": sorted(results, key=lambda row: (row["verdict"], str(row["company"]))),
        "liveBoards": live_boards,
    }


# --- Registered boards -------------------------------------------------------

TERMINAL_HTTP_STATUSES = frozenset({404, 410})
REGISTRY_VERDICT_FLAGGED = "flagged"
REGISTRY_VERDICT_REVIEW = "review"
REGISTRY_VERDICT_OK = "ok"
REGISTRY_VERDICT_INCONCLUSIVE = "inconclusive"

HttpGet = Callable[..., tuple[int, str]]

# The adapters whose board model names both a board page and a per-tenant list API, so a
# dead verdict can rest on two endpoints. Static listings, Teamtailor, JazzHR, Workday and
# Dayforce are absent on purpose: they publish one URL, and a lone 404 is exactly the
# verdict the guardrail forbids -- a wrong endpoint 404s on healthy rows too.
PROBE_ADAPTERS = frozenset(
    {
        "ashby",
        "bamboohr",
        "breezy",
        "greenhouse",
        "lever",
        "personio",
        "pinpoint",
        "recruitee",
        "smartrecruiters",
        "workable",
    }
)

# Greenhouse serves boards from two data-residency regions. The page host follows the API
# the row resolves to; the API host itself has no board pages.
_GREENHOUSE_PAGE_HOSTS = {
    "boards-api.greenhouse.io": "job-boards.greenhouse.io",
    "boards.eu.greenhouse.io": "job-boards.eu.greenhouse.io",
}


def _row_text(row: Mapping[str, Any], *keys: str) -> str:
    for key in keys:
        text = clean_text(row.get(key))
        if text:
            return text
    return ""


def _row_url(row: Mapping[str, Any], *keys: str) -> str:
    text = _row_text(row, *keys)
    return text if text.startswith("http") else ""


def _row_id_url(row: Mapping[str, Any]) -> str:
    parts = str(row.get("id") or "").split(":", 2)
    value = parts[2] if len(parts) == 3 else ""
    return value if value.startswith("http") else ""


def _origin(value: str) -> str:
    parsed = urlparse(str(value or ""))
    if not parsed.scheme or not parsed.netloc:
        return ""
    return f"{parsed.scheme}://{parsed.netloc}"


def _path_tenant(value: Any, pattern: str) -> str:
    match = re.search(pattern, str(value or ""), re.IGNORECASE)
    return match.group(1).strip("/") if match else ""


def _greenhouse_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    tenant = (
        _row_text(row, "tenant", "slug")
        or _path_tenant(_row_url(row, "api_url"), r"v1/boards/([^/?#]+)")
        or _path_tenant(_row_id_url(row), r"greenhouse:slug:([^:]+)")
    )
    if not tenant:
        return None
    api_url = greenhouse_row_api_url(tenant, row)
    page_host = _GREENHOUSE_PAGE_HOSTS.get(urlparse(api_url).netloc.lower(), "")
    if not page_host:
        page_host = "job-boards.greenhouse.io"
    return api_url, f"https://{page_host}/{tenant}"


def _lever_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    account = _row_text(row, "account", "tenant", "slug") or _path_tenant(
        _row_url(row, "api_url"), r"v0/postings/([^/?#]+)"
    )
    if not account:
        return None
    return (
        f"https://api.lever.co/v0/postings/{account}?mode=json",
        f"https://jobs.lever.co/{account}",
    )


def _ashby_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    board_url = _row_url(row, "board_url", "careersUrl")
    tenant = _row_text(row, "tenant", "slug") or _path_tenant(
        board_url, r"jobs\.ashbyhq\.com/([^/?#]+)"
    )
    if not tenant:
        return None
    return (
        f"https://api.ashbyhq.com/posting-api/job-board/{tenant}",
        f"https://jobs.ashbyhq.com/{tenant}",
    )


def _smartrecruiters_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    company = _row_text(row, "company_id", "tenant", "slug") or _path_tenant(
        _row_url(row, "api_url"), r"v1/companies/([^/?#]+)/postings"
    )
    if not company:
        return None
    return (
        f"https://api.smartrecruiters.com/v1/companies/{company}/postings",
        f"https://jobs.smartrecruiters.com/{company}",
    )


def _hosted_endpoints(
    row: Mapping[str, Any], *, page_path: str, api_path: str
) -> tuple[str, str] | None:
    """Subdomain-tenanted boards: the host is the board, the paths are the two views."""
    origin = ""
    for value in (
        _row_url(row, "api_url", "feed_url", "board_url", "listing_url", "careersUrl"),
        _row_id_url(row),
    ):
        origin = _origin(value)
        if origin:
            break
    if not origin:
        return None
    return f"{origin}{api_path}", f"{origin}{page_path}"


def _workable_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    account = _row_text(row, "account", "tenant", "slug") or _path_tenant(
        _row_url(row, "api_url"), r"/accounts/([^/?#]+)"
    )
    if not account:
        return None
    return (
        f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true",
        f"https://apply.workable.com/{account}/",
    )


_ENDPOINT_BUILDERS: dict[str, Callable[[Mapping[str, Any]], tuple[str, str] | None]] = {
    "ashby": _ashby_endpoints,
    "bamboohr": lambda row: _hosted_endpoints(row, page_path="/careers", api_path="/careers/list"),
    "breezy": lambda row: _hosted_endpoints(row, page_path="/", api_path="/json"),
    "greenhouse": _greenhouse_endpoints,
    "lever": _lever_endpoints,
    "personio": lambda row: _hosted_endpoints(row, page_path="/", api_path="/xml"),
    "pinpoint": lambda row: _hosted_endpoints(row, page_path="/", api_path="/postings.json"),
    "recruitee": lambda row: _hosted_endpoints(row, page_path="/", api_path="/api/offers/"),
    "smartrecruiters": _smartrecruiters_endpoints,
    "workable": _workable_endpoints,
}


def registry_board_endpoints(row: Mapping[str, Any]) -> tuple[str, str] | None:
    """The URL the fetcher reads and the board's own page, or ``None``.

    Built from the row's own evidence -- host, tenant and locator URLs -- so a row whose
    adapter publishes only a listing stays out of the probe rather than being judged on
    one endpoint.
    """
    builder = _ENDPOINT_BUILDERS.get(clean_text(row.get("adapter")).lower())
    if builder is None:
        return None
    return builder(row)


def is_probeable_registry_row(row: Mapping[str, Any]) -> bool:
    """An enabled, active row on an adapter whose board has two endpoints to compare."""
    if clean_text(row.get("adapter")).lower() not in PROBE_ADAPTERS:
        return False
    if row.get("enabledByDefault") is not True:
        return False
    if str(row.get("registryState") or "active").strip().lower() != "active":
        return False
    return registry_board_endpoints(row) is not None


def registry_probe_group(row: Mapping[str, Any], api_url: str) -> str:
    """The URL shape a control must share with the boards it vouches for.

    The adapter name is the shape, except for Greenhouse, whose US and EU endpoints are
    different templates and need separate controls.
    """
    adapter = clean_text(row.get("adapter")).lower()
    if adapter == "greenhouse":
        region = "eu" if urlparse(api_url).netloc.lower() == "boards.eu.greenhouse.io" else "us"
        return f"greenhouse:{region}"
    return adapter


def registry_verdict(api_status: int, page_status: int) -> str:
    """Two endpoints decide a board; anything less is not a verdict.

    A lone 404 behind a live page is ``review``, and a challenge or server error is
    ``inconclusive`` -- a probe that could not ask has said nothing about the board.
    """
    if api_status in TERMINAL_HTTP_STATUSES and page_status in TERMINAL_HTTP_STATUSES:
        return REGISTRY_VERDICT_FLAGGED
    if api_status in TERMINAL_HTTP_STATUSES or page_status in TERMINAL_HTTP_STATUSES:
        return REGISTRY_VERDICT_REVIEW
    if api_status == 200 and page_status == 200:
        return REGISTRY_VERDICT_OK
    return REGISTRY_VERDICT_INCONCLUSIVE


def probe_registry_board(
    row: Mapping[str, Any], *, http_get_fn: HttpGet = http_get, timeout: float = 40.0
) -> dict[str, Any]:
    endpoints = registry_board_endpoints(row)
    if endpoints is None:
        raise ValueError(f"no two-endpoint board shape for {row.get('id')!r}")
    api_url, page_url = endpoints
    api_status, _ = http_get_fn(api_url, timeout=timeout)
    page_status, _ = http_get_fn(page_url, timeout=timeout)
    return {
        "id": clean_text(row.get("id")),
        "adapter": clean_text(row.get("adapter")).lower(),
        "group": registry_probe_group(row, api_url),
        "host": clean_text(row.get("host")) or urlparse(page_url).netloc,
        "tenant": _row_text(row, "tenant", "slug", "account", "company_id")
        or urlparse(page_url).netloc,
        "apiUrl": api_url,
        "pageUrl": page_url,
        "apiStatus": api_status,
        "pageStatus": page_status,
        "verdict": registry_verdict(api_status, page_status),
    }


def probe_registry(
    rows: Sequence[Mapping[str, Any]], *, http_get_fn: HttpGet = http_get, timeout: float = 40.0
) -> dict[str, Any]:
    """Probe registered boards under a control derived from each URL shape.

    A control is a board that can be renamed, moved or retired, so it is derived per group
    from the registry itself: the first enabled board of that shape that answers both
    endpoints is alive by construction and vouches for the endpoint template. One control
    is not reused across adapters, because a wrong Lever or Ashby template 404s healthy
    boards just as the EU API move did.

    A group with no answering board cannot judge its candidates -- the template, the
    network or the boards could be at fault -- so its verdicts are withheld and counted,
    never reported as dead.
    """
    candidates = [row for row in rows if is_probeable_registry_row(row)]
    groups: dict[str, list[Mapping[str, Any]]] = {}
    for row in candidates:
        endpoints = registry_board_endpoints(row)
        assert endpoints is not None
        groups.setdefault(registry_probe_group(row, endpoints[0]), []).append(row)

    controls: dict[str, dict[str, Any]] = {}
    blocked: dict[str, int] = {}
    boards: list[dict[str, Any]] = []
    for group, group_rows in groups.items():
        control: dict[str, Any] | None = None
        group_boards: list[dict[str, Any]] = []
        for row in group_rows:
            board = probe_registry_board(row, http_get_fn=http_get_fn, timeout=timeout)
            if control is None and board["verdict"] == REGISTRY_VERDICT_OK:
                control = board
            else:
                group_boards.append(board)
        if control is None:
            blocked[group] = len(group_rows)
            continue
        controls[group] = control
        boards.extend(group_boards)
    return {
        "blocked": not controls,
        "control": next(iter(controls.values()), None),
        "controls": controls,
        "blockedGroups": blocked,
        "scanned": len(candidates),
        "withheld": sum(blocked.values()),
        "boards": boards,
    }


def render_registry(result: Mapping[str, Any]) -> str:
    lines = ["registered board probe"]
    for group, control in result["controls"].items():
        lines.append(
            f"  control {group} {control['id'] or control['tenant']}: "
            f"api={control['apiStatus']} page={control['pageStatus']}"
        )
    for group, count in result["blockedGroups"].items():
        lines.append(
            f"  WITHHELD {group}: none of {count} boards answered both endpoints; "
            "verdicts withheld rather than read as dead"
        )
    if result["blocked"]:
        lines.append(
            f"BLOCKED: none of {result['scanned']} registered boards answered on both "
            "endpoints, so no verdict is trustworthy"
        )
        return "\n".join(lines)
    lines.append(f"  registered boards judged: {len(result['boards'])}")
    for verdict in (
        REGISTRY_VERDICT_FLAGGED,
        REGISTRY_VERDICT_REVIEW,
        REGISTRY_VERDICT_INCONCLUSIVE,
    ):
        for board in result["boards"]:
            if board["verdict"] == verdict:
                lines.append(
                    f"  {verdict.upper():<12} {board['group']} {board['id'] or board['tenant']}: "
                    f"api={board['apiStatus']} page={board['pageStatus']}"
                )
    if not any(board["verdict"] == REGISTRY_VERDICT_FLAGGED for board in result["boards"]):
        lines.append("  no registered board returned 404/410 on both endpoints")
    return "\n".join(lines)


def render_summary(result: Mapping[str, Any]) -> str:
    if result.get("aborted"):
        return f"ABORTED: {result['control']['detail']}\n{result.get('note', '')}"
    lines = [f"control: {result['control']['detail']} (ok)", "", "verdicts:"]
    for verdict, count in sorted(result["verdictCounts"].items()):
        lines.append(f"  {count:>4}  {verdict}")
    lines.append("")
    for row in result["jobs"]:
        lines.append(
            f"[{row['verdict']:<12}] {str(row['company'])[:24]:<26} {str(row['title'])[:40]:<42}"
        )
        lines.append(f"{'':<15}{row['reason']}")
    return "\n".join(lines)


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", type=Path, help="coverage_audit report.json (job mode)")
    parser.add_argument("--registry", type=Path, help="registry JSON (registered board mode)")
    parser.add_argument("--out", type=Path, help="where to write the JSON report")
    parser.add_argument("--timeout", type=float, default=40.0)
    args = parser.parse_args(argv)
    if args.report is not None and args.registry is not None:
        parser.error("name one of --report or --registry, not both")

    if args.registry is not None:
        registry = json.loads(args.registry.read_text(encoding="utf-8"))
        rows = registry if isinstance(registry, list) else list(registry.get("rows") or [])
        result = probe_registry(rows, timeout=args.timeout)
        if args.out is not None:
            _write_json(args.out, result)
        print(render_registry(result))
        # 2 means the probe could not judge every shape, which is not a clean run: a
        # withheld group is evidence of nothing, not evidence the boards are alive.
        if result["blocked"] or result["blockedGroups"]:
            return 2
        return 1 if any(b["verdict"] == REGISTRY_VERDICT_FLAGGED for b in result["boards"]) else 0

    if args.report is None:
        parser.error("name one of --report or --registry")
    report = json.loads(args.report.read_text(encoding="utf-8"))
    result = probe_report(report, timeout=args.timeout)
    if args.out is not None:
        _write_json(args.out, result)
        _write_json(args.out.with_name("live-boards.json"), result["liveBoards"])
    print(render_summary(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
