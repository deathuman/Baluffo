#!/usr/bin/env python3
"""Retire dead boards from a registry, with evidence and a control.

The R classification split the refused cross-site redirects into four kinds; only
``site_gone_or_moved`` (closure or acquisition) is terminal. Retirement is a visibility
change with real consequences -- the plan's standing rule is not to retire a board without
saying so -- so this tool demands three things before it writes anything:

1. terminal evidence for the row's source URL, in one of two shapes: a
   ``site_gone_or_moved`` redirect classification, or a ``board_not_found`` probe in which
   the board root **and** the page the fetcher reads both answer 404/410,
2. that evidence holding **now** (the fetch report is a snapshot; the probe decides), and
3. a known-good control board passing through the same probe in the same run, so "the
   probe is broken" and "the board is gone" cannot be confused.

The transition itself (``transition_registry_to_retired``) refuses without all three, so a
bug here cannot land a silent retirement.

Usage:
  python tools/coverage_retire.py --report <fetch-report.json[.gz]> \\
      --registry data/defaults/source-registry-active.seed.json --out _out/coverage/retire-plan.json
  python tools/coverage_retire.py ... --candidates _out/umbrel-cleanup/candidates.json \\
      --out _out/umbrel-cleanup/retire-plan.json
  python tools/coverage_retire.py ... --apply --expect-rows N
"""

from __future__ import annotations

import argparse
import gzip
import json
import re
import shutil
import ssl
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

_TOOLS_DIR = str(Path(__file__).resolve().parent)
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)
_ROOT_DIR = str(Path(__file__).resolve().parents[1])
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)

from coverage_board_identity import (  # noqa: E402, I001
    build_candidate,
    candidate_identity,
    registry_identity,
)
from src.source_discovery.redirect_classification import (  # noqa: E402
    SITE_GONE,
    classify_cross_site_redirect,
)
from src.source_registry_state import (  # noqa: E402
    REGISTRY_REASON_EVIDENCE_GATED_RETIRE,
    RETIRE_PROBE_TERMINAL_CLASSIFICATION,
    RETIRE_TERMINAL_CLASSIFICATION,
    RETIRE_TERMINAL_HTTP_STATUSES,
    transition_registry_to_rejected,
)

try:  # pragma: no cover - certifi is a declared dependency; the fallback is for slims
    import certifi

    _TLS_CONTEXT: ssl.SSLContext | None = ssl.create_default_context(cafile=certifi.where())
except Exception:  # noqa: BLE001
    _TLS_CONTEXT = None

_UA = "baluffo-coverage-retire"
_REDIRECT_RE = re.compile(r"Unsafe static redirect from (\S+) to ([^;\s]+)", re.IGNORECASE)
_SOURCE_URL_KEYS = ("sourceUrl", "source_url", "url", "sourceURL")
# A worksheet also carries boards that kept jobs and boards that failed only on the
# other machine. Neither is a retirement candidate for this run.
_CANDIDATE_BUCKETS = frozenset({"shared_zero", "umbrel_only_zero"})

# A board root that serves today, so a probe failure on a candidate is evidence about the
# candidate rather than about the probe. Verified 200 through this exact path.
CONTROL_ROOT = "https://job-boards.greenhouse.io/2k"


def _load_json(path: Path) -> Any:
    raw = path.read_bytes()
    if path.suffix == ".gz":
        raw = gzip.decompress(raw)
    return json.loads(raw.decode("utf-8"))


def _write_json(path: Path, payload: Any) -> None:
    """Write JSON back in the shape the path names: gzip when it ends in ``.gz``.

    The live registry is ``source-registry-active.json.gz``. Writing plain text to that
    name produced a file no gzip reader could open, so the apply's own read-back -- and
    every tool after it -- failed on the registry it had just written.
    """
    text = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    if path.suffix == ".gz":
        with gzip.open(path, mode="wt", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        return
    path.write_text(text, encoding="utf-8")


def _host(url: str) -> str:
    return (urlparse(str(url or "")).hostname or "").strip().lower().removeprefix("www.")


def extract_redirect_pairs(report: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Every ``Unsafe static redirect from S to T`` pair in the report's source errors."""
    pairs: list[tuple[str, str]] = []
    for row in report.get("sources") or []:
        if not isinstance(row, Mapping):
            continue
        pairs.extend(_REDIRECT_RE.findall(str(row.get("error") or "")))
    return pairs


def classified_terminal_sources(pairs: Sequence[tuple[str, str]]) -> dict[str, str]:
    """Source URL -> target URL for pairs classified ``site_gone_or_moved``."""
    terminal: dict[str, str] = {}
    for source_url, target_url in pairs:
        classification = classify_cross_site_redirect(source_url, target_url)
        if classification.kind == SITE_GONE and source_url not in terminal:
            terminal[source_url] = target_url
    return terminal


def extract_candidate_sources(payload: Any) -> list[dict[str, str]]:
    """Read zero-output candidates from a worksheet or a plain list.

    The worksheet is deliberately allowed to be either the full ``candidates.json``
    shape (``buckets`` of row dicts) or a simple list of URLs. Provider-family rows
    have no ``sourceUrl`` and are skipped: a family row is not a board identity and
    cannot be retired by host.
    """
    rows: list[Any] = []
    if isinstance(payload, list):
        rows = payload
    elif isinstance(payload, Mapping):
        buckets = payload.get("buckets")
        if isinstance(buckets, Mapping):
            for key, value in buckets.items():
                if key in _CANDIDATE_BUCKETS and isinstance(value, list):
                    rows.extend(value)
        for key in ("candidates", "sources"):
            value = payload.get(key)
            if isinstance(value, list):
                rows.extend(value)

    candidates: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in rows:
        if isinstance(row, str):
            source_url = row.strip()
            name = ""
            reason = ""
        elif isinstance(row, Mapping):
            source_url = ""
            for key in _SOURCE_URL_KEYS:
                source_url = str(row.get(key) or "").strip()
                if source_url:
                    break
            name = str(row.get("name") or "")
            reason = str(row.get("failureBucket") or row.get("zeroKeptClassification") or "")
        else:
            continue
        if not source_url or source_url in seen:
            continue
        seen.add(source_url)
        candidates.append({"source_url": source_url, "name": name, "reason": reason})
    return candidates


def probe_root(url: str, *, timeout: float) -> dict[str, Any]:
    request = Request(url, headers={"User-Agent": _UA})
    try:
        with urlopen(request, timeout=timeout, context=_TLS_CONTEXT) as response:
            return {
                "ok": True,
                "status": int(getattr(response, "status", 200) or 200),
                "final_url": str(response.geturl()),
            }
    except HTTPError as exc:
        return {"ok": False, "status": int(exc.code), "final_url": url, "error": f"HTTP {exc.code}"}
    except (URLError, OSError, ValueError) as exc:
        return {"ok": False, "status": 0, "final_url": url, "error": type(exc).__name__}


def _root_of(url: str) -> str:
    parsed = urlparse(str(url or ""))
    return f"https://{parsed.hostname or ''}/"


def root_is_terminal(
    source_url: str, *, timeout: float, allow_unreachable: bool = True
) -> tuple[bool, dict[str, Any]]:
    """Whether the source's board root is gone, judged now rather than from the snapshot.

    Terminal means: the root answers 404/410, or redirects to a different site that
    classifies ``site_gone_or_moved``. A challenge or server error (403/429/5xx) is
    *not* terminal -- unproven is not gone. An unreachable host is terminal only in
    the legacy redirect path (``allow_unreachable=True``); candidate cleanup requires
    a terminal HTTP answer because a DNS/timeout failure is not evidence of closure.
    """
    source_root = _root_of(source_url)
    probes: list[dict[str, Any]] = []
    for candidate in (source_root, source_root.replace("https://", "http://", 1)):
        probe = probe_root(candidate, timeout=timeout)
        probes.append(probe)
        if probe["ok"]:
            final_host = _host(str(probe["final_url"]))
            if final_host == _host(candidate):
                return False, {**probe, "checked": candidate}
            classification = classify_cross_site_redirect(candidate, str(probe["final_url"]))
            terminal = classification.kind == SITE_GONE
            return terminal, {
                **probe,
                "checked": candidate,
                "classification": classification.kind,
            }
        if probe["status"] in RETIRE_TERMINAL_HTTP_STATUSES:
            return True, {**probe, "checked": candidate}
        if probe["status"]:
            # An HTTP answer that is neither a page nor gone (403/429/5xx): unproven.
            return False, {**probe, "checked": candidate}
        # status 0: a transport failure on this scheme; the other scheme may still answer.
    result = {"terminal_by": "unreachable", "checked": source_root, "probes": probes}
    return (True if allow_unreachable else False), result


def match_registry_rows(
    rows: Sequence[Mapping[str, Any]], source_url: str
) -> list[Mapping[str, Any]]:
    """Rows on the source's host, preferring an exact listing-URL match.

    Host plus tenant, never a label: the registry carries one board as both "Lost Boys
    Interactive" and "Lost Boys Interactive (Embracer Group)", and a label-keyed join
    retires the wrong row.
    """
    _adapter, host, tenant = candidate_identity(build_candidate(source_url))
    if not host:
        return []
    exact: list[Mapping[str, Any]] = []
    same_host: list[Mapping[str, Any]] = []
    for row in rows:
        parsed = registry_identity(str(row.get("id") or ""))
        if parsed is None:
            continue
        _row_adapter, row_host, row_tenant = parsed
        if row_host != host:
            continue
        if tenant and row_tenant and tenant != row_tenant:
            continue
        same_host.append(row)
        if str(source_url).strip().lower() in str(row.get("id") or "").lower():
            exact.append(row)
    return exact or same_host


def _control_probe(*, timeout: float) -> dict[str, Any]:
    probe = probe_root(CONTROL_ROOT, timeout=timeout)
    final_host = _host(str(probe.get("final_url"))) if probe["ok"] else ""
    control_ok = bool(probe["ok"]) and final_host == _host(CONTROL_ROOT)
    return {"ok": control_ok, "root": CONTROL_ROOT, "probe": probe}


def _terminal_evidence(source_url: str, *, timeout: float) -> dict[str, Any] | None:
    """Terminal evidence for one candidate, from the board root and the page itself.

    Candidate mode has no redirect to classify: a zero-output row is gone because the
    page the fetcher reads stopped answering. That is ``board_not_found``, and it needs
    both endpoints -- the guardrail against calling a board dead from one 404 -- so a
    page 404 behind a serving root is not evidence and neither is the reverse. A root
    that redirects off-site still carries its redirect classification, which is the
    legacy evidence and stays ``site_gone_or_moved``.
    """
    terminal, root_probe = root_is_terminal(source_url, timeout=timeout, allow_unreachable=False)
    if not terminal:
        return None
    if root_probe.get("classification") == SITE_GONE:
        return {"classification": SITE_GONE, "probe": {"terminal": True, **root_probe}}
    page = probe_root(source_url, timeout=timeout)
    if page["ok"] or page["status"] not in RETIRE_TERMINAL_HTTP_STATUSES:
        return None
    endpoints = [
        {
            "url": str(root_probe.get("checked") or _root_of(source_url)),
            "status": root_probe["status"],
        },
        {"url": source_url, "status": page["status"]},
    ]
    return {
        "classification": RETIRE_PROBE_TERMINAL_CLASSIFICATION,
        "probe": {"terminal": True, "endpoints": endpoints, "page": page},
    }


def build_plan(
    report_path: Path,
    registry_path: Path,
    *,
    timeout: float,
    limit: int | None = None,
    candidates_path: Path | None = None,
) -> dict[str, Any]:
    report = _load_json(report_path)
    registry = _load_json(registry_path)
    rows = registry if isinstance(registry, list) else list(registry.get("rows") or [])
    pairs = extract_redirect_pairs(report)
    candidate_mode = candidates_path is not None
    candidate_rows = (
        extract_candidate_sources(_load_json(candidates_path)) if candidate_mode else []
    )
    if candidate_mode:
        # Candidate mode: the worksheet already selected zero-output rows. The probe,
        # not the row's report status, decides whether the board is actually gone.
        terminal_sources = {row["source_url"]: row for row in candidate_rows}
    else:
        terminal_sources = {
            source_url: {"source_url": source_url, "target_url": target_url}
            for source_url, target_url in classified_terminal_sources(pairs).items()
        }
    control = _control_probe(timeout=timeout)

    retired: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for source_url, source_meta in sorted(terminal_sources.items()):
        if limit is not None and len(retired) >= limit:
            break
        matched = match_registry_rows(rows, source_url)
        if not matched:
            skipped.append({"source_url": source_url, "why": "no registry row on that host"})
            continue
        if candidate_mode:
            evidence = _terminal_evidence(source_url, timeout=timeout)
            if evidence is None:
                skipped.append(
                    {"source_url": source_url, "why": "board root or page still answers"}
                )
                continue
        else:
            terminal, probe = root_is_terminal(source_url, timeout=timeout, allow_unreachable=True)
            if not terminal:
                skipped.append(
                    {"source_url": source_url, "why": "board root still answers", "probe": probe}
                )
                continue
            evidence = {"classification": SITE_GONE, "probe": {"terminal": True, **probe}}
        for row in matched:
            retired.append(
                {
                    "row": dict(row),
                    "source_url": source_url,
                    "target_url": str(source_meta.get("target_url") or ""),
                    "classification": evidence["classification"],
                    "probe": evidence["probe"],
                    "control": control,
                }
            )
    return {
        "report": str(report_path),
        "registry": str(registry_path),
        "candidates": len(candidate_rows),
        "pairs": len(pairs),
        "terminal_sources": len(terminal_sources),
        "control": control,
        "retired": retired,
        "skipped": skipped,
    }


def render(plan: Mapping[str, Any]) -> str:
    lines = [
        f"report: {plan['report']}",
        f"registry: {plan['registry']}",
        f"  redirect pairs in report : {plan['pairs']}",
        f"  candidate sources        : {plan.get('candidates', 0)}",
        f"  terminal sources         : {plan['terminal_sources']}",
        f"  control ({plan['control']['root']}) : {'ok' if plan['control']['ok'] else 'FAILED'}",
        f"  rows to retire           : {len(plan['retired'])}",
        f"  skipped                  : {len(plan['skipped'])}",
        "",
        f"{'row id':<78} source",
        "-" * 130,
    ]
    for item in plan["retired"][:40]:
        lines.append(f"{str(item['row'].get('id'))[:78]:<78} {item['source_url']}")
    for item in plan["skipped"][:10]:
        lines.append(f"  skip: {item['source_url']} -- {item['why']}")
    return "\n".join(lines)


def transition_registry_to_retired(
    row: dict[str, Any],
    *,
    classification: str,
    probe: Mapping[str, Any],
    actor: str,
    at: str | None = None,
) -> dict[str, Any]:
    """Retire a row, but only with terminal evidence.

    The gate lives here rather than in the caller, so no code path can retire a board
    without the evidence the plan requires, in one of two shapes:

    - a ``site_gone_or_moved`` redirect classification (closure or acquisition -- the
      rebrand, migration and downgrade kinds are explicitly *not* terminal), with a
      board-root probe that came back terminal;
    - a ``board_not_found`` probe: the page the fetcher reads *and* the board root both
      answered 404/410, so neither a lone endpoint nor a challenge can carry a retirement.

    Both need a known-good control passing through the same probe. Anything else raises
    rather than retiring: the costliest direction for this decision to err in is retiring
    a live board, and the Bungie rebrand is what that looked like the last time it was
    guessed.
    """
    kind = str(classification or "").strip().lower()
    if kind == RETIRE_TERMINAL_CLASSIFICATION:
        if not bool(probe.get("terminal")):
            raise ValueError("refusing to retire: the board-root probe did not come back terminal")
    elif kind == RETIRE_PROBE_TERMINAL_CLASSIFICATION:
        endpoints = [item for item in probe.get("endpoints") or [] if isinstance(item, Mapping)]
        if (
            not bool(probe.get("terminal"))
            or len({str(item.get("url") or "") for item in endpoints}) < 2
        ):
            raise ValueError(
                "refusing to retire: a board-gone verdict needs both the board root and the "
                "endpoint the fetcher reads"
            )
        if any(item.get("status") not in RETIRE_TERMINAL_HTTP_STATUSES for item in endpoints):
            raise ValueError("refusing to retire: an endpoint did not answer 404/410")
    else:
        raise ValueError(
            f"refusing to retire: classification {classification!r} is not "
            f"{RETIRE_TERMINAL_CLASSIFICATION!r} (a rebrand, migration or downgrade is not terminal)"
        )
    if not bool(probe.get("control_ok")):
        raise ValueError(
            "refusing to retire: the known-good control failed through the same probe, so the "
            "probe proves nothing"
        )
    return transition_registry_to_rejected(
        row,
        reason=REGISTRY_REASON_EVIDENCE_GATED_RETIRE,
        actor=actor,
        at=at,
    )


def prepare_retirements(plan: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Retired rows from a plan, through the gated transition.

    Raises (via the transition) if any item lacks its classification, its terminal probe or
    a passing control -- so a control that failed mid-run cannot half-apply a plan.
    """
    prepared: list[dict[str, Any]] = []
    for item in plan["retired"]:
        prepared.append(
            transition_registry_to_retired(
                item["row"],
                classification=item["classification"],
                probe={**item["probe"], "control_ok": bool(plan["control"]["ok"])},
                actor="coverage_retire_evidence_gate",
            )
        )
    return prepared


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--registry", required=True, type=Path)
    parser.add_argument("--candidates", type=Path, help="worksheet or URL list for 404/410 cleanup")
    parser.add_argument("--out", type=Path, help="where to write the plan (dry run)")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--expect-rows", type=int)
    parser.add_argument("--backup-dir", type=Path, default=Path("_out/coverage/retire-backups"))
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args(argv)

    plan = build_plan(
        args.report,
        args.registry,
        timeout=args.timeout,
        limit=args.limit,
        candidates_path=args.candidates,
    )
    print(render(plan))

    prepared = prepare_retirements(plan)

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(
            json.dumps(
                {"retired": prepared, "skipped": plan["skipped"]}, indent=2, ensure_ascii=False
            ),
            encoding="utf-8",
        )
        print(f"\nplan written to {args.out} (not applied)")

    if not args.apply:
        print("dry run: nothing written. Re-run with --apply to write.")
        return 0

    if args.expect_rows is not None and len(prepared) != args.expect_rows:
        raise SystemExit(
            f"expected {args.expect_rows} retirement rows, found {len(prepared)}; refusing to write"
        )

    registry = _load_json(args.registry)
    rows = registry if isinstance(registry, list) else list(registry.get("rows") or [])
    by_id = {str(row.get("id")): index for index, row in enumerate(rows)}
    missing = [row["id"] for row in prepared if str(row.get("id")) not in by_id]
    if missing:
        raise SystemExit(f"rows absent from the registry: {sorted(missing)[:5]}")

    args.backup_dir.mkdir(parents=True, exist_ok=True)
    backup = args.backup_dir / args.registry.name
    shutil.copy2(args.registry, backup)

    for row in prepared:
        rows[by_id[str(row["id"])]] = row
    _write_json(args.registry, rows)

    readback = _load_json(args.registry)
    read_rows = readback if isinstance(readback, list) else list(readback.get("rows") or [])
    states = {str(row.get("id")): str(row.get("registryState")) for row in read_rows}
    not_retired = [row["id"] for row in prepared if states.get(str(row.get("id"))) != "rejected"]
    if not_retired:
        raise SystemExit(f"read-back found {len(not_retired)} rows not rejected: {not_retired[:5]}")
    print(f"backup: {backup}")
    print(f"retired {len(prepared)} rows in {args.registry}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
