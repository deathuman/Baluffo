"""Plan and re-probe the audited pending-source cleanup.

The 2026-12-18 audit found three pending shapes: dead or blocked weak pages,
same-studio multi-page URL chains, and healthy empty pages.  This leaf owns the
classification and chain canonicalisation shared by the planner tool and the
startup cleanup migration.  It never mutates a registry row itself.

AI boundary owns: pending weak-page classification, same-studio chain merge
planning, and card/browser re-probe decisions for pending static pages.
AI boundary search before contracts: source registry board identity, pending
merge, seed sync migration engine, and registry cleanup planner tests.
AI boundary verify: ``python -m pytest tests/test_source_registry_pending_cleanup.py``.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src.shared.utils import parse_iso
from src.source_registry_auto_approval import row_has_weak_signal
from src.source_registry_board_identity import (
    board_identity,
    chain_identity,
)
from src.source_registry_identity import canonicalize_careers_url, static_listing_url_alias

MIGRATION_ID = "pending_weak_and_chain_cleanup_v1"

# The audit's 45 dead or blocked weak static pages (HTTP not 200/202, with a
# passing known-good control).  The live rows carry older probe evidence, so
# these fresh audit verdicts are carried as migration data, like seed sync's
# retired-row table.  The planner derives the same set from retire_candidates.csv.
WEAK_STATIC_DEAD_IDS = frozenset(
    {
        "static:listing_url:http://tmesistudio.com/careers",
        "static:listing_url:http://www.raylightgames.com/careers-2/",
        "static:listing_url:https://app.mokahr.com/apply/yostar/26843#/",
        "static:listing_url:https://aresstudio.in/career",
        "static:listing_url:https://asbointeractive.com/jobs",
        "static:listing_url:https://careers.11bitstudios.com",
        "static:listing_url:https://careers.fromsoftware.jp/career.html",
        "static:listing_url:https://careers.nimblegiant.com/jobs",
        "static:listing_url:https://careers.otherside-e.com/jobs",
        "static:listing_url:https://careers.pahdolabs.com/",
        "static:listing_url:https://careers.redhillgames.com/jobs",
        "static:listing_url:https://careers.smilegate.com/careers",
        "static:listing_url:https://careers.smilegate.com/jobs",
        "static:listing_url:https://coreloop.gg/#careers",
        "static:listing_url:https://darkartssoftware.com/jobs",
        "static:listing_url:https://dotlabs.it/careers",
        "static:listing_url:https://framebreak.se",
        "static:listing_url:https://frogdice.com/jobs/",
        "static:listing_url:https://gameestudio.com/hiring/",
        "static:listing_url:https://highstonegames.com/careers",
        "static:listing_url:https://kaigangames.com/careers",
        "static:listing_url:https://lucky-vr.breezy.hr/careers",
        "static:listing_url:https://lucky-vr.breezy.hr/jobs",
        "static:listing_url:https://onjoyride.com",
        "static:listing_url:https://optimaed.com",
        "static:listing_url:https://outrightgames.com/careers",
        "static:listing_url:https://outrightgames.com/jobs",
        "static:listing_url:https://pixovr.com",
        "static:listing_url:https://ravenage.games",
        "static:listing_url:https://ravenscourt.games",
        "static:listing_url:https://reflectorentertainment.com",
        "static:listing_url:https://tequilaworks.com/en/careers",
        "static:listing_url:https://uncappedgames.com",
        "static:listing_url:https://www.8circuitstudios.com/careers.html",
        "static:listing_url:https://www.arkane-studios.com/en/careers",
        "static:listing_url:https://www.arkane-studios.com/en/lyon#careers",
        "static:listing_url:https://www.aurorapunks.com/career",
        "static:listing_url:https://www.baba-entertainment.com/careers",
        "static:listing_url:https://www.miscgames.no/careers",
        "static:listing_url:https://www.miscgames.no/jobs",
        "static:listing_url:https://www.mothandflamevr.com/careers",
        "static:listing_url:https://www.mothandflamevr.com/jobs",
        "static:listing_url:https://www.nintendo-europe.com/careers",
        "static:listing_url:https://www.nintendo-europe.com/jobs",
        "static:listing_url:https://www.paradoxinteractive.com/careers",
    }
)
# The audit's 41 past-jobs weak static pages (HTTP 200 with jobs > 0).  Startup
# auto-reprobe re-probes these rows with the card extractor or browser fallback.
WEAK_STATIC_REPROBE_IDS = frozenset(
    {
        "static:listing_url:http://www.ekosystem.com",
        "static:listing_url:https://athinkingape.com/careers/",
        "static:listing_url:https://bethesdagamestudios.com/#careers",
        "static:listing_url:https://bkomstudios.com/careers",
        "static:listing_url:https://bkomstudios.com/jobs",
        "static:listing_url:https://careers.draftkings.com/jobs/",
        "static:listing_url:https://careers.dsdambuster.com/vacancies",
        "static:listing_url:https://careers.epam.com/en/jobs",
        "static:listing_url:https://careers.miniclip.com/careers?locale=en_gb",
        "static:listing_url:https://careers.miniclip.com/jobs?locale=en_gb",
        "static:listing_url:https://careers.playstation.com/#listings",
        "static:listing_url:https://fusegames.com/careers",
        "static:listing_url:https://hangar13games.com/careers/",
        "static:listing_url:https://joinbytedance.com/search",
        "static:listing_url:https://jyammagames.com/careers-art/",
        "static:listing_url:https://lilsnack.co/company/jobs",
        "static:listing_url:https://midwestgames.com/jobs",
        "static:listing_url:https://nocodestudio.com/jobs",
        "static:listing_url:https://outfit7.com/careers",
        "static:listing_url:https://playags.com",
        "static:listing_url:https://recruit.kakaogames.com/en/",
        "static:listing_url:https://softrains.games",
        "static:listing_url:https://tempogames.com/careers",
        "static:listing_url:https://www.artstation.com/jobs/c/scansmatter",
        "static:listing_url:https://www.bandainamcoent.com/careers#join",
        "static:listing_url:https://www.cipsoft.com/de/karriere/stellenangebote",
        "static:listing_url:https://www.crazylabs.com/careers/remote/",
        "static:listing_url:https://www.crystald.com/careers",
        "static:listing_url:https://www.gamecity.ne.jp/recruit/202305/",
        "static:listing_url:https://www.grampus.co/career/insidegrampus",
        "static:listing_url:https://www.matrixgames.com/careers",
        "static:listing_url:https://www.matrixgames.com/jobs",
        "static:listing_url:https://www.mobilityware.com/jobs/",
        "static:listing_url:https://www.ninjatheory.com/careers/opportunities",
        "static:listing_url:https://www.playtika.com/careers/all/",
        "static:listing_url:https://www.pocketsizedhands.com/studio",
        "static:listing_url:https://www.refold.io/index.html",
        "static:listing_url:https://www.slitherine.com",
        "static:listing_url:https://www.slitherine.com/careers",
        "static:listing_url:https://www.slitherine.com/jobs",
        "static:listing_url:https://www.spekter.games",
    }
)
_RETIRE_REASON = "dead_or_blocked_weak_static_page"
_MERGE_REASON = "same_studio_duplicate_page"
_TERMINAL_BROWSER_STATUSES = frozenset({404, 410})


def _row_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or row.get("sourceId") or "").strip()


def _coerce_int(value: Any) -> int | None:
    text = str(value if value is not None else "").strip()
    if not text:
        return None
    try:
        return int(float(text))
    except (TypeError, ValueError, OverflowError):
        return None


def classify_weak_probe(http_status: Any, jobs: Any, *, control_ok: bool = True) -> str:
    """Classify one weak static page from a fresh HTTP probe and job count.

    A 200 page with zero jobs is empty but healthy.  A 200 page with jobs is a
    re-probe candidate before any retirement.  Every other HTTP result is a
    dead/blocked candidate only when the probe's control passed.
    """
    code = str(http_status if http_status is not None else "").strip().lower()
    job_count = _coerce_int(jobs) or 0
    if not code:
        return "review"
    if code == "200":
        return "reprobe" if job_count > 0 else "empty_healthy"
    if code == "202":
        return "review"
    return "retire" if control_ok else "review"


def load_weak_probes_csv(path: Path | str) -> dict[str, dict[str, Any]]:
    """Read weak_static rows from the audit's retire_candidates.csv."""
    probes: dict[str, dict[str, Any]] = {}
    with Path(path).open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            if str(row.get("category") or "").strip() != "weak_static":
                continue
            source_id = str(row.get("source_id") or "").strip()
            if not source_id:
                continue
            probes[source_id] = {
                "http": str(row.get("http") or "").strip(),
                "jobs": _coerce_int(row.get("jobs")) or 0,
                "url": str(row.get("url") or "").strip(),
                "reason": str(row.get("reason") or "").strip(),
            }
    return probes


def _state_index(
    state: Mapping[str, Sequence[Mapping[str, Any]]],
) -> dict[str, tuple[str, dict[str, Any]]]:
    index: dict[str, tuple[str, dict[str, Any]]] = {}
    for bucket in ("active", "pending", "rejected"):
        for raw in state.get(bucket) or []:
            if not isinstance(raw, Mapping):
                continue
            row_id = _row_id(raw)
            if row_id:
                index[row_id] = (bucket, dict(raw))
    return index


def _classify_weak_rows(
    state: Mapping[str, Sequence[Mapping[str, Any]]],
    weak_probes: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, Any]:
    index = _state_index(state)
    probes: dict[str, Mapping[str, Any]] = {}
    if weak_probes is not None:
        probes = {
            str(key): value for key, value in weak_probes.items() if isinstance(value, Mapping)
        }
    else:
        for source_id in WEAK_STATIC_DEAD_IDS:
            if source_id in index:
                probes[source_id] = {"http": "dead", "jobs": 0}
    entries: list[dict[str, Any]] = []
    for source_id, probe in probes.items():
        found = index.get(source_id)
        if found is None:
            continue
        bucket, row = found
        http_status = probe.get("http")
        control_ok = bool(probe.get("control_ok", True))
        action = (
            "retire"
            if weak_probes is None and source_id in WEAK_STATIC_DEAD_IDS
            else classify_weak_probe(http_status, probe.get("jobs"), control_ok=control_ok)
        )
        entries.append(
            {
                "id": source_id,
                "bucket": bucket,
                "action": action,
                "http": str(http_status or ""),
                "jobs": _coerce_int(probe.get("jobs")) or 0,
                "url": str(probe.get("url") or _primary_url(row)),
                "reason": str(probe.get("reason") or ""),
            }
        )
    entries.sort(key=lambda item: item["id"])
    return {
        "entries": entries,
        "retire": [item for item in entries if item["action"] == "retire"],
        "reprobe": [item for item in entries if item["action"] == "reprobe"],
        "emptyHealthy": [item for item in entries if item["action"] == "empty_healthy"],
        "review": [item for item in entries if item["action"] == "review"],
    }


def _primary_url(row: Mapping[str, Any]) -> str:
    for key in ("listing_url", "listingUrl", "careersUrl", "board_url", "url"):
        value = str(row.get(key) or "").strip()
        if value.startswith(("http://", "https://")):
            return value
    pages = row.get("pages")
    if isinstance(pages, list):
        for page in pages:
            value = str(page or "").strip()
            if value.startswith(("http://", "https://")):
                return value
    row_id = _row_id(row)
    parts = row_id.split(":", 2)
    if len(parts) == 3 and parts[2].startswith(("http://", "https://")):
        return parts[2]
    return ""


def _url_quality(row: Mapping[str, Any]) -> tuple[int, int, int, int, int, int]:
    url = _primary_url(row)
    parsed = urlparse(url)
    path = (parsed.path or "").lower().rstrip("/")
    careerish = any(
        token in path
        for token in ("career", "job", "join", "hiring", "vacanc", "opening", "position", "work")
    )
    host = (parsed.hostname or "").lower()
    return (
        1 if careerish else 0,
        1 if not parsed.query else 0,
        1 if parsed.scheme == "https" else 0,
        1 if not host.startswith("www.") else 0,
        1 if path not in {"", "/"} else 0,
        -len(path),
    )


def _canonical_sort_key(row: Mapping[str, Any], retire_ids: set[str]) -> tuple[Any, ...]:
    row_id = _row_id(row)
    jobs = max(
        _coerce_int(row.get("jobsFound")) or 0,
        _coerce_int(row.get("sampleCount")) or 0,
    )
    weak = row_has_weak_signal(dict(row))
    probe_raw = row.get("probeEvidence")
    probe: Mapping[str, Any] = probe_raw if isinstance(probe_raw, Mapping) else {}
    probe_status = str(row.get("lastProbeStatus") or probe.get("status") or "").strip().lower()
    probed_at = parse_iso(str(row.get("lastProbedAt") or probe.get("lastAttemptAt") or ""))
    quality = _url_quality(row)
    return (
        1 if row_id in retire_ids else 0,
        0 if jobs > 0 else 1,
        1 if weak else 0,
        0 if probe_status in {"ok", "success"} else 1,
        *(-value for value in quality),
        -(probed_at.timestamp() if probed_at is not None else 0.0),
        len(row_id),
        row_id,
    )


def _static_page_identity(row: Mapping[str, Any]) -> str:
    url = _primary_url(row)
    if not url:
        return ""
    return static_listing_url_alias(url) or canonicalize_careers_url(url)


def build_same_studio_chains(
    pending_rows: Sequence[Mapping[str, Any]],
    active_rows: Sequence[Mapping[str, Any]] = (),
    *,
    retire_ids: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Plan one canonical URL per same-studio multi-page chain.

    Shared ATS roots are already excluded by ``chain_identity``.  A group whose
    page URL matches an active row, or whose members share one exact page
    identity, is an exact-duplicate chain handled by duplicate policy, not a
    multi-page merge.  The canonical row keeps the most live, non-weak page; the
    remaining URLs are merged into it.
    """
    retiring = set(retire_ids or ())
    active_boards = {board_identity(row) for row in active_rows if board_identity(row)}
    groups: dict[str, dict[str, Any]] = {}
    for raw in pending_rows:
        if not isinstance(raw, Mapping):
            continue
        row = dict(raw)
        if str(row.get("adapter") or "").strip().lower() != "static":
            continue
        signal, key, label = chain_identity(row)
        if not signal or not key:
            continue
        group = groups.setdefault(key, {"key": key, "label": label, "rows": []})
        group["rows"].append(row)

    chains: list[dict[str, Any]] = []
    for key in sorted(groups):
        rows = groups[key]["rows"]
        if len(rows) < 2:
            continue
        boards = [board_identity(row) for row in rows]
        if any(board in active_boards for board in boards if board):
            continue
        # Exact-duplicate pending chains repeat one static page (scheme/www/
        # slash variants); compare the page key, not the provider-derived
        # identity, so two different Oracle-host pages sharing a site path stay
        # a multi-page studio chain.
        pages = [_static_page_identity(row) for row in rows]
        non_empty_pages = [page for page in pages if page]
        if len(set(non_empty_pages)) < len(non_empty_pages):
            continue
        ordered = sorted(rows, key=lambda row: _canonical_sort_key(row, retiring))
        canonical = ordered[0]
        canonical_id = _row_id(canonical)
        member_ids = [_row_id(row) for row in rows]
        duplicate_ids = [_row_id(row) for row in ordered[1:]]
        dead_overlap = [row_id for row_id in duplicate_ids if row_id in retiring]
        chains.append(
            {
                "chainKey": key,
                "label": groups[key]["label"],
                "canonicalId": canonical_id,
                "canonicalUrl": _primary_url(canonical),
                "memberIds": sorted(member_ids),
                "duplicateIds": sorted(duplicate_ids),
                "removedIds": sorted(row_id for row_id in duplicate_ids if row_id not in retiring),
                "deadOverlapIds": sorted(dead_overlap),
                "allMembersDead": all(row_id in retiring for row_id in member_ids),
            }
        )
    return chains


def build_pending_cleanup_plan(
    state: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    weak_probes: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the full pending cleanup plan, including probe and chain counts."""
    pending = [dict(row) for row in state.get("pending") or [] if isinstance(row, Mapping)]
    active = [dict(row) for row in state.get("active") or [] if isinstance(row, Mapping)]
    weak = _classify_weak_rows(state, weak_probes)
    retire_ids = {entry["id"] for entry in weak["retire"] if entry["bucket"] == "pending"}
    chains = build_same_studio_chains(pending, active, retire_ids=retire_ids)
    merge_rows: list[dict[str, Any]] = []
    merge_by_id: dict[str, str] = {}
    for chain in chains:
        for row_id in chain["removedIds"]:
            merge_rows.append(
                {
                    "id": row_id,
                    "bucket": "pending",
                    "coveredBySourceId": chain["canonicalId"],
                    "chainKey": chain["chainKey"],
                    "label": chain["label"],
                    "reason": _MERGE_REASON,
                }
            )
            merge_by_id[row_id] = chain["canonicalId"]
    total_duplicate_rows = sum(len(chain["duplicateIds"]) for chain in chains)
    overlap_retire = sum(len(chain["deadOverlapIds"]) for chain in chains)
    counts = {
        "weak_static": len(weak["entries"]),
        "retire": len(weak["retire"]),
        "retire_pending": len(retire_ids),
        "empty_healthy": len(weak["emptyHealthy"]),
        "reprobe": len(weak["reprobe"]),
        "reprobe_pending": sum(1 for item in weak["reprobe"] if item["bucket"] == "pending"),
        "review": len(weak["review"]),
        "merge_chains": len(chains),
        "merge_chain_rows": sum(len(chain["memberIds"]) for chain in chains),
        "merge_duplicate_rows": total_duplicate_rows,
        "merge_rows": len(merge_rows),
        "merge_overlap_retire": overlap_retire,
    }
    return {
        "weak": weak,
        "chains": chains,
        "mergeRows": merge_rows,
        "mergeBySourceId": merge_by_id,
        "retireRows": [
            {
                "id": entry["id"],
                "bucket": entry["bucket"],
                "reason": _RETIRE_REASON,
                "http": entry["http"],
                "url": entry["url"],
            }
            for entry in weak["retire"]
            if entry["bucket"] == "pending"
        ],
        "counts": counts,
    }


def _html_job_count(row: Mapping[str, Any], html: str, url: str) -> int | None:
    if not html:
        return None
    try:
        from src.jobs.adapters.plugins.static._rendered_cards import extract_rendered_card_jobs
    except ImportError:
        return None
    try:
        jobs = extract_rendered_card_jobs(
            html,
            page_url=url,
            company=str(row.get("studio") or row.get("name") or ""),
            source_id=_row_id(row),
            allow_any_anchor=True,
        )
    except (TypeError, ValueError):
        return None
    return len(jobs)


def http_status_from_error(error: str) -> int | None:
    text = str(error or "")
    match = re.search(r"\b(?:HTTP Error|HTTP)\s+([1-5]\d{2})\b", text, re.IGNORECASE)
    if match:
        return int(match.group(1))
    match = re.search(r"(?<![:/\d])([45]\d{2})(?!\d)", text)
    return int(match.group(1)) if match else None


def _reprobe_result(
    row_id: str,
    url: str,
    *,
    decision: str,
    jobs: int,
    method: str,
    error: str = "",
    http_status: int | None = None,
) -> dict[str, Any]:
    return {
        "id": row_id,
        "url": url,
        "ok": decision != "failed",
        "decision": decision,
        "jobs": jobs,
        "method": method,
        "error": error if decision == "failed" else "",
        "httpStatus": http_status,
    }


def _browser_probe(
    row: Mapping[str, Any],
    url: str,
    try_browser: Callable[[str, int], tuple[str, str]],
    timeout_s: int,
) -> tuple[str, int | None, str]:
    try:
        browser_html, browser_error = try_browser(url, int(timeout_s))
    except (OSError, RuntimeError, TimeoutError, ValueError, OverflowError) as exc:
        return "", None, str(exc)
    if not browser_html:
        return "", None, str(browser_error or "")
    jobs = _html_job_count(row, str(browser_html), url)
    if jobs is None:
        return "", None, str(browser_error or "browser HTML produced no card count")
    return str(browser_html), jobs, ""


def reprobe_weak_static_page(
    row: Mapping[str, Any],
    *,
    fetch_html: Callable[[str, int], str] | None = None,
    try_browser: Callable[[str, int], tuple[str, str]] | None = None,
    timeout_s: int = 10,
) -> dict[str, Any]:
    """Re-probe one past-jobs weak page with the card extractor or browser.

    The result is advisory: ``keep`` means the fresh card parse found openings,
    ``empty_healthy`` means a 200 page parsed to zero openings, and ``failed``
    means neither the HTTP fetch nor the browser produced usable HTML.
    """
    row_id = _row_id(row)
    url = _primary_url(row)
    if not url:
        return _reprobe_result(
            row_id, "", decision="failed", jobs=0, method="", error="missing URL"
        )
    if fetch_html is None:
        from src.source_discovery.web_search_fetch import fetch_text

        fetch_html = fetch_text
    html = ""
    error = ""
    method = ""
    http_status: int | None = None
    try:
        html = str(fetch_html(url, int(timeout_s)) or "")
        method = "card_extractor"
        if html:
            http_status = 200
    except (OSError, RuntimeError, TimeoutError, ValueError, OverflowError) as exc:
        error = str(exc)
        http_status = http_status_from_error(error)
    jobs = _html_job_count(row, html, url) if html else None
    if (
        try_browser is not None
        and (jobs is None or jobs == 0)
        and http_status not in _TERMINAL_BROWSER_STATUSES
    ):
        browser_html, browser_jobs, browser_error = _browser_probe(row, url, try_browser, timeout_s)
        if browser_jobs is not None:
            html, jobs, method, error = browser_html, browser_jobs, "browser_card_extractor", ""
            http_status = 200
        elif not error:
            error = browser_error
            if http_status is None:
                http_status = http_status_from_error(browser_error)
    if not html or jobs is None:
        return _reprobe_result(
            row_id,
            url,
            decision="failed",
            jobs=0,
            method=method,
            error=error or "no usable HTML",
            http_status=http_status,
        )
    decision = "keep" if jobs > 0 else "empty_healthy"
    return _reprobe_result(
        row_id, url, decision=decision, jobs=jobs, method=method, http_status=http_status
    )


def default_browser_probe(url: str, timeout_s: int) -> tuple[str, str]:
    try:
        from src.jobs.pipeline_source_loop import resolve_fetch_browser_fallback_helper

        helper = resolve_fetch_browser_fallback_helper()
    except ImportError:
        return "", "browser fallback unavailable"
    if helper is None:
        return "", "browser fallback unavailable"
    try:
        return helper(url, int(timeout_s))
    except (OSError, RuntimeError, TimeoutError, ValueError, OverflowError) as exc:
        return "", str(exc)


def reprobe_weak_static_pages(
    rows: Sequence[Mapping[str, Any]],
    *,
    fetch_html: Callable[[str, int], str] | None = None,
    try_browser: Callable[[str, int], tuple[str, str]] | None = None,
    timeout_s: int = 10,
    browser_fallback: bool = False,
) -> list[dict[str, Any]]:
    """Run the card/browser re-probe over the past-jobs weak page rows."""
    browser = try_browser
    if browser is None and browser_fallback:
        browser = default_browser_probe
    results: list[dict[str, Any]] = []
    for entry in rows:
        row = dict(entry)
        if not row.get("listing_url") and row.get("url"):
            row["listing_url"] = row["url"]
        results.append(
            reprobe_weak_static_page(
                row, fetch_html=fetch_html, try_browser=browser, timeout_s=timeout_s
            )
        )
    return results


__all__ = [
    "MIGRATION_ID",
    "WEAK_STATIC_DEAD_IDS",
    "WEAK_STATIC_REPROBE_IDS",
    "build_pending_cleanup_plan",
    "build_same_studio_chains",
    "classify_weak_probe",
    "default_browser_probe",
    "http_status_from_error",
    "load_weak_probes_csv",
    "reprobe_weak_static_page",
    "reprobe_weak_static_pages",
]
