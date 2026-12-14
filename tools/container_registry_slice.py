#!/usr/bin/env python3
"""Apply a registry slice to a Baluffo container through its admin API.

The container has no add/retire endpoint: adding is ``POST /sources/manual``
(URL -> candidate row, pending, disabled) followed by ``POST /registry/approve``
(pending -> active, which is what sets ``enabledByDefault``), and retiring is
``POST /registry/demote-active`` (active -> pending) followed by
``POST /registry/reject`` (pending -> rejected). Both directions are reversible
(``/registry/restore-rejected`` + ``/registry/approve`` undo a retirement;
``/registry/delete`` removes an added row).

Read-back uses only live surfaces. The served ``source-registry-*.json`` files
are a published snapshot a mutation does not refresh, so they are captured as
a served pre-image, not a live backup, and never used to decide what the live
registry holds. Counts come from the exact summary. Per-id proof is the
idempotent probe returning zero when the first call moved every named row. The
row surfaces hold 500 rows per bucket, so a row missing from them proves
nothing: every retirement id goes to the apply API regardless.

Usage::

    python tools/container_registry_slice.py --base-url http://host:8877 \\
        --slice _out/container-slice/slice.json
    # prints the plan; add --apply with the expected counts to write

    python tools/container_registry_slice.py --base-url http://host:8877 \\
        --from-rows _out/fetch_a7225e7489-repoint-proposed.json \\
        --expect-additions 13
    # plan only; add --apply --expect-additions 13 --expect-retirements 0 \\
    # --expect-approved <count from the plan> to write

A slice built with ``--from-rows`` carries the expected route for each row. The
client checks the route the container returns from ``/sources/manual``: adapter,
tenant when present, and the primary endpoint. A mismatch is deleted and refused,
never approved. A different id for the same board identity is accepted: the Ashby
manual path writes an ``api_url`` id for a planned ``board_url`` id, and both fold
to one board. A different board is still deleted and refused. A refusal also stops
the approval of every other row, so the active set stays unchanged. The read-back
repeats the route check for rows the 500-row surface shows. The plan prints the
app version and warns when the slice needs the manual-add route truth. It refuses any build below
``MANUAL_ADD_FIX_VERSION`` when the slice needs that fix; 0.3.077-0.3.079 build
the US Lever host or add the custom Teamtailor domain as static. The served
``source-registry-*.json`` files are a published export, not the live store:
take a host-level ``/data`` backup before ``--apply``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tools.container_registry_routes import (  # noqa: E402
    MANUAL_ADD_FIX_VERSION,
    build_slice_from_rows,
    needs_route_truth,
    route_problems,
    version_at_least,
)
from tools.coverage_board_identity import registry_identity  # noqa: E402

DEFAULT_OUT = REPO_ROOT / "_out" / "container-slice"
BUCKETS = ("active", "pending", "rejected")


def _now() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def _dump(path: Path, payload: Any, *, indent: int = 2) -> None:
    path.write_text(json.dumps(payload, indent=indent, ensure_ascii=False) + "\n", encoding="utf-8")


def _request(
    base_url: str, path: str, *, payload: dict[str, Any] | None = None, timeout: int = 180
) -> Any:
    url = f"{base_url.rstrip('/')}{path}"
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if data else {},
        method="POST" if data else "GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read()
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"{path}: HTTP {exc.code} {exc.read()[:300]!r}") from exc
    except (urllib.error.URLError, TimeoutError) as exc:
        raise SystemExit(f"{path}: {exc}") from exc
    try:
        return json.loads(body.decode("utf-8"))
    except ValueError:
        return {"raw": body[:200].decode("utf-8", "replace")}


def fetch_snapshot(base_url: str) -> dict[str, Any]:
    """Read the served exports and the live read surfaces. No files."""
    summary = _request(base_url, "/registry/summary?view=exact")
    try:
        ready = _request(base_url, "/app/ready", timeout=30)
    except SystemExit:
        ready = {}
    exports: dict[str, list[dict[str, Any]]] = {}
    for bucket in BUCKETS:
        try:
            rows = _request(base_url, f"/source-registry-{bucket}.json", timeout=120)
        except SystemExit:
            rows = []
        exports[bucket] = (
            [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
        )
    table = _request(
        base_url, "/registry/sources?buckets=active,pending,rejected&limitPerBucket=500"
    )
    conflicts = [
        row
        for row in (_request(base_url, "/registry/conflicts?view=full").get("conflicts") or [])
        if isinstance(row, dict)
    ]
    return {
        "summaryResponse": summary,
        "summary": summary.get("summary") or {},
        "appVersion": str(ready.get("appVersion") or ""),
        "exports": exports,
        "table": table,
        "conflicts": conflicts,
    }


def write_preimage(directory: Path, data: dict[str, Any]) -> dict[str, int]:
    """Write the served pre-image and the live read surfaces to disk."""
    directory.mkdir(parents=True, exist_ok=True)
    _dump(directory / "summary.json", data["summaryResponse"])
    served: dict[str, int] = {}
    for bucket in BUCKETS:
        published = data["exports"][bucket]
        _dump(directory / f"published-{bucket}.json", published, indent=1)
        served[bucket] = len(published)
    _dump(directory / "table-500.json", data["table"])
    _dump(directory / "conflicts.json", data["conflicts"])
    return served


def snapshot(base_url: str, directory: Path) -> dict[str, Any]:
    """Capture the served pre-image and the live read surfaces."""
    data = fetch_snapshot(base_url)
    table = data["table"]
    return {
        "summary": data["summary"],
        "appVersion": data["appVersion"],
        "served": write_preimage(directory, data),
        "table": (table.get("sources") or {}) if isinstance(table, dict) else {},
        "conflicts": data["conflicts"],
    }


def _surface_rows(snap: dict[str, Any]) -> dict[str, tuple[str, dict[str, Any]]]:
    """Rows the live surfaces show, with their bucket. Both surfaces are capped."""
    rows: dict[str, tuple[str, dict[str, Any]]] = {}
    for bucket in BUCKETS:
        for row in (snap.get("table") or {}).get(bucket) or []:
            if isinstance(row, dict) and row.get("id"):
                rows[str(row["id"])] = (bucket, row)
    for conflict in snap.get("conflicts") or []:
        for row in conflict.get("rows") or []:
            if isinstance(row, dict) and row.get("id"):
                bucket = str(row.get("registryState") or "").strip().lower()
                rows[str(row["id"])] = (bucket or "conflict", row)
    return rows


def build_plan(slice_payload: dict[str, Any], snap: dict[str, Any]) -> dict[str, Any]:
    """Resolve the slice against the live surfaces.

    ``seen`` marks an addition the live row surfaces show, so the operator sees
    which manual adds will likely come back as duplicates. The surfaces hold 500
    rows per bucket, so this is a hint, not a decision: the apply sends every
    addition anyway and the duplicate is caught from the response id. A seen row
    also gets a route check against the surface, which can catch a wrong route
    before the write.
    """
    summary = snap["summary"]
    if not bool(summary.get("summaryExact")):
        raise SystemExit(
            "refusing: /registry/summary?view=exact returned summaryExact=false; "
            "the plan needs normalized counts"
        )
    surface = _surface_rows(snap)
    additions: list[dict[str, Any]] = []
    for item in slice_payload.get("additions") or []:
        if not (isinstance(item, dict) and item.get("id")):
            continue
        source_id = str(item["id"])
        route = dict(item.get("route") or {})
        seen_entry = surface.get(source_id)
        seen_bucket = seen_entry[0] if seen_entry else ""
        surface_row = seen_entry[1] if seen_entry else None
        surface_problems = (
            route_problems(route, surface_row)
            if surface_row and surface_row.get("adapter") and route
            else []
        )
        additions.append(
            {
                "id": source_id,
                "url": str(item.get("boardUrl") or ""),
                "seen": bool(seen_entry),
                "seenBucket": seen_bucket,
                "route": route,
                "routeProblems": surface_problems,
            }
        )
    raw_retirements = list(slice_payload.get("retirements") or [])
    retirements = [item.strip() for item in raw_retirements if isinstance(item, str)]
    if len(retirements) != len(raw_retirements):
        raise SystemExit("slice retirements must be id strings")
    served = {bucket: int((snap.get("served") or {}).get(bucket) or 0) for bucket in BUCKETS}
    seen_counts = {
        bucket: sum(1 for item in additions if item["seenBucket"] == bucket) for bucket in BUCKETS
    }
    return {
        "additions": additions,
        "retirements": retirements,
        "appVersion": str(snap.get("appVersion") or ""),
        "served": served,
        "servedMatchesLive": served
        == {
            "active": int(summary.get("activeCount") or 0),
            "pending": int(summary.get("pendingCount") or 0),
            "rejected": int(summary.get("rejectedCount") or 0),
        },
        # The 500-row surface is capped, so this is an upper bound: a row it
        # hides can still be an active or rejected duplicate.
        "seenCounts": seen_counts,
        "approvedAtMost": len(additions) - seen_counts["active"] - seen_counts["rejected"],
        "routeTruthWarning": any(needs_route_truth(item.get("route") or {}) for item in additions),
        "before": {
            "active": int(summary.get("activeCount") or 0),
            "pending": int(summary.get("pendingCount") or 0),
            "rejected": int(summary.get("rejectedCount") or 0),
            "stateHash": str(summary.get("stateHash") or ""),
            "summaryExact": True,
        },
    }


def print_plan(plan: dict[str, Any]) -> None:
    before = plan["before"]
    seen = sum(1 for item in plan["additions"] if item["seen"])
    print(f"APP version={plan.get('appVersion') or 'unknown'}")
    print(
        f"CONTAINER active={before['active']} pending={before['pending']} "
        f"rejected={before['rejected']} stateHash={before['stateHash'][:12]}"
    )
    served = plan.get("served") or {}
    print(
        f"SERVED active={served.get('active', 0)} pending={served.get('pending', 0)} "
        f"rejected={served.get('rejected', 0)} (published export; not live)"
    )
    if not plan.get("servedMatchesLive"):
        print(
            "WARNING: the served export differs from the live registry. "
            "Do not use it as the backup before apply."
        )
    if plan.get("routeTruthWarning"):
        print("ROUTE TRUTH: the plan includes an EU Lever or custom-domain Teamtailor board.")
        print(
            f"  The container must run {MANUAL_ADD_FIX_VERSION} or later; earlier builds "
            "build api.lever.co and add the custom Teamtailor domain as static."
        )
    print(f"ADD ({len(plan['additions'])}) seen-in-surface={seen}")
    seen_counts = plan.get("seenCounts") or {}
    print(
        f"SEEN active={seen_counts.get('active', 0)} pending={seen_counts.get('pending', 0)} "
        f"rejected={seen_counts.get('rejected', 0)}"
    )
    print(
        f"APPROVED AT MOST {plan.get('approvedAtMost', len(plan['additions']))} "
        "(the 500-row surface is capped; the actual can be lower)"
    )
    for item in plan["additions"]:
        mark = f"seen:{item.get('seenBucket')}" if item["seen"] else "not seen"
        print(f"  [{mark}] {item['id']}  <- {item['url']}")
        route = item.get("route") or {}
        if route:
            detail = " ".join(
                f"{key}={route.get(key)}"
                for key in ("adapter", "tenant", "api_url", "listing_url")
                if route.get(key)
            )
            print(f"      route {detail}")
        for problem in item.get("routeProblems") or []:
            print(f"      ROUTE CHECK: {problem}")
    print(f"RETIRE ({len(plan['retirements'])})")
    for retirement in plan["retirements"]:
        print(f"  {retirement}")


def apply_plan(base_url: str, plan: dict[str, Any], *, out_dir: Path) -> dict[str, Any]:
    log: dict[str, Any] = {"additions": [], "approvalRefused": False}

    resolved: list[str] = []
    for item in plan["additions"]:
        result = _request(base_url, "/sources/manual", payload={"url": item["url"]})
        status = str(result.get("status") or "")
        resolved_id = str(result.get("sourceId") or "")
        route = item.get("route") or {}
        problems = route_problems(route, result.get("source")) if route else []
        log["additions"].append(
            {
                "expectedId": item["id"],
                "status": status,
                "resolvedId": resolved_id,
                "routeProblems": problems,
            }
        )
        if status not in {"added", "duplicate"}:
            print(f"  manual {item['id']}: {status} {result.get('message') or ''}")
            continue
        if not resolved_id:
            print(f"  manual {item['id']}: {status} with no sourceId; refusing")
            log["additions"][-1]["status"] = "missing-id"
            continue
        expected_identity = registry_identity(str(item["id"]))
        resolved_identity = registry_identity(resolved_id)
        folded = bool(
            resolved_id
            and resolved_id != item["id"]
            and expected_identity
            and expected_identity == resolved_identity
        )
        if resolved_id and resolved_id != item["id"] and not folded:
            # Inference produced a different board (typically a static row instead
            # of the provider board), which is the duplicate this slice exists to
            # remove. Undo our own add and refuse the approval.
            print(f"  manual {item['id']}: resolved as {resolved_id}; refusing")
            log["additions"][-1]["status"] = "id-mismatch"
            if status == "added":
                _request(base_url, "/registry/delete", payload={"ids": [resolved_id]})
                log["additions"][-1]["deleted"] = True
            continue
        if folded:
            # The id spelling differs but the board identity is the same. The
            # Ashby manual path returns an api_url id for a planned board_url id;
            # deleting it would tombstone the board the slice wants to add.
            print(
                f"  manual {item['id']}: resolved as {resolved_id} "
                "(same board identity); checking route"
            )
        if problems:
            # The id is right but the row points somewhere else. This is the
            # quieter failure: an EU Lever board built against api.lever.co, or a
            # Teamtailor custom domain whose tenant became `jobs`.
            print(f"  manual {item['id']}: route check failed: {'; '.join(problems)}; refusing")
            log["additions"][-1]["status"] = "route-mismatch"
            if status == "added":
                _request(base_url, "/registry/delete", payload={"ids": [resolved_id]})
                log["additions"][-1]["deleted"] = True
            continue
        if folded:
            # Only an accepted, route-checked fold is recorded as an identity fold.
            log["additions"][-1]["identityFolded"] = True
        resolved.append(resolved_id)
    refused = [
        row
        for row in log["additions"]
        if row["status"] not in {"added", "duplicate"} or row.get("routeProblems")
    ]
    if refused:
        # A manual add cannot be rolled back without a tombstone, so the apply
        # cannot be atomic. It can still keep the active set unchanged: no row
        # is approved and no retirement runs when any addition is refused.
        log["approvalRefused"] = True
        log["refusedIds"] = [row["expectedId"] for row in refused]
        log["pendingIds"] = resolved
        print(f"refusing to approve: {len(refused)} row(s) failed; the active set is unchanged")
        if resolved:
            print(f"  rows left for review: {', '.join(resolved)}")
    else:
        if resolved:
            approved = _request(base_url, "/registry/approve", payload={"ids": resolved})
            log["approved"] = int(approved.get("approved") or 0)
            print(f"approved {log['approved']} of {len(resolved)}")

        if plan["retirements"]:
            demoted = _request(
                base_url, "/registry/demote-active", payload={"ids": plan["retirements"]}
            )
            log["demoted"] = int(demoted.get("demoted") or 0)
            print(f"demoted {log['demoted']} of {len(plan['retirements'])}")
            rejected = _request(base_url, "/registry/reject", payload={"ids": plan["retirements"]})
            log["rejected"] = int(rejected.get("rejected") or 0)
            print(f"rejected {log['rejected']} of {len(plan['retirements'])}")

    _dump(out_dir / "apply-log.json", log)
    return log


def apply_refusal(plan: dict[str, Any], *, apply: bool) -> str:
    """Refuse a build that lacks the manual-add route fix."""
    version = str(plan.get("appVersion") or "")
    if (
        apply
        and plan.get("routeTruthWarning")
        and not version_at_least(version, MANUAL_ADD_FIX_VERSION)
    ):
        return (
            f"refusing apply: {version or 'unknown'} does not include the manual-add "
            f"route fix; {MANUAL_ADD_FIX_VERSION} or later is required"
        )
    return ""


def expected_counts(before: dict[str, Any], log: dict[str, Any]) -> dict[str, int]:
    """Bucket counts the apply log should produce. A duplicate may move a pending row."""
    approved = int(log.get("approved") or 0)
    demoted = int(log.get("demoted") or 0)
    rejected = int(log.get("rejected") or 0)
    added = sum(1 for row in log["additions"] if row["status"] == "added")
    return {
        "active": int(before["active"]) - demoted + approved,
        "pending": int(before["pending"]) + demoted + added - approved - rejected,
        "rejected": int(before["rejected"]) + rejected,
    }


def _probe(base_url: str, path: str, key: str, ids: list[str]) -> list[str]:
    if not ids:
        return []
    again = _request(base_url, path, payload={"ids": ids})
    moved = int(again.get(key) or 0)
    return [f"{path} probe moved {moved} rows"] if moved else []


def _route_check(
    plan: dict[str, Any], log: dict[str, Any], after_rows: dict[str, tuple[str, dict[str, Any]]]
) -> tuple[list[str], list[str]]:
    """Check the planned route on the manual response and the read-back."""
    routes = {str(item["id"]): item.get("route") or {} for item in plan["additions"]}
    problems: list[str] = []
    checked: list[str] = []
    for row in log["additions"]:
        if row["status"] not in {"added", "duplicate"}:
            problems.append(f"{row['expectedId']}: manual status {row['status']}")
        for problem in row.get("routeProblems") or []:
            problems.append(f"{row['expectedId']}: route {problem}")
        route = routes.get(row["expectedId"]) or {}
        actual_entry = after_rows.get(row["resolvedId"] or row["expectedId"])
        actual_row = actual_entry[1] if actual_entry else None
        if route and actual_row:
            for problem in route_problems(route, actual_row):
                problems.append(f"{row['expectedId']}: after route {problem}")
            checked.append(str(row["expectedId"]))
    return problems, checked


def verify(
    base_url: str,
    plan: dict[str, Any],
    log: dict[str, Any],
    *,
    out_dir: Path,
    out_ts: str,
    expect_approved: int | None = None,
) -> tuple[list[str], dict[str, Any]]:
    problems: list[str] = []
    after = snapshot(base_url, out_dir / f"after-{out_ts}")
    after_summary = after["summary"]
    before = plan["before"]
    approved = int(log.get("approved") or 0)
    demoted = int(log.get("demoted") or 0)
    rejected = int(log.get("rejected") or 0)
    added = sum(1 for row in log["additions"] if row["status"] == "added")
    expected = expected_counts(before, log)
    actual = {
        "active": int(after_summary.get("activeCount") or 0),
        "pending": int(after_summary.get("pendingCount") or 0),
        "rejected": int(after_summary.get("rejectedCount") or 0),
    }
    if expected != actual:
        problems.append(f"bucket counts {actual} != expected {expected}")
    if str(after_summary.get("stateHash") or "") == before["stateHash"]:
        problems.append("stateHash unchanged after apply")
    if expect_approved is not None and approved != expect_approved:
        problems.append(f"approved {approved} != expected {expect_approved}")
    if log.get("approvalRefused"):
        problems.append(f"approval refused: {', '.join(log.get('refusedIds') or ['unknown row'])}")
    # A duplicate may already have been active, so approval can move more rows
    # than this run added; it must never move fewer.
    if approved < added:
        problems.append(f"approved {approved} < {added} rows added by this run")

    # Idempotent, id-scoped probes: each must move nothing. A probe is only
    # idempotent when the apply already moved every row it names; otherwise the
    # "probe" would complete the write it is meant to verify. A refused route is
    # never named: approving it would activate the row the client just refused.
    approve_ids = (
        [
            row["resolvedId"] or row["expectedId"]
            for row in log["additions"]
            if row["status"] in {"added", "duplicate"}
        ]
        if approved >= added
        else []
    )
    retirement_ids = (
        plan["retirements"]
        if demoted == len(plan["retirements"]) and rejected == len(plan["retirements"])
        else []
    )
    probes = (
        ("/registry/demote-active", "demoted", retirement_ids),
        ("/registry/reject", "rejected", retirement_ids),
        ("/registry/approve", "approved", approve_ids),
    )
    for path, key, ids in probes:
        problems.extend(_probe(base_url, path, key, ids))
    after_rows = _surface_rows(after)
    still_active = [
        rid for rid in plan["retirements"] if rid in after_rows and after_rows[rid][0] == "active"
    ]
    if still_active:
        problems.append(f"retired ids still in active surface: {still_active}")
    route_problems_found, route_checked = _route_check(plan, log, after_rows)
    problems.extend(route_problems_found)

    verification = {
        "expected": expected,
        "actual": actual,
        "expectApproved": expect_approved,
        "approvalRefused": bool(log.get("approvalRefused")),
        "stateHashBefore": before["stateHash"],
        "stateHashAfter": str(after_summary.get("stateHash") or ""),
        "routeChecked": route_checked,
        "problems": problems,
    }
    _dump(out_dir / "verify.json", verification)
    return problems, verification


def _write_receipt(
    args: argparse.Namespace,
    plan: dict[str, Any],
    log: dict[str, Any],
    verification: dict[str, Any],
) -> None:
    receipt = {
        "appliedAt": datetime.now(UTC).isoformat(),
        "baseUrl": args.base_url,
        "slice": str(args.slice or args.from_rows or "(verify-only)"),
        "backup": plan["backup"],
        "appVersion": plan.get("appVersion") or "",
        "seenCounts": plan.get("seenCounts") or {},
        "approvedAtMost": plan.get("approvedAtMost"),
        "routeTruthWarning": bool(plan.get("routeTruthWarning")),
        "approvalRefused": bool(log.get("approvalRefused")),
        "pendingIds": log.get("pendingIds") or [],
        "backupNote": (
            "The served source-registry-*.json files are a published export, not the "
            "live store. Take a host-level /data backup before apply."
        ),
        "before": plan["before"],
        "served": plan.get("served") or {},
        "expectApproved": args.expect_approved,
        "after": verification["actual"],
        "stateHashAfter": verification["stateHashAfter"],
        "additions": log["additions"],
        "routeProblems": [
            f"{row['expectedId']}: {problem}"
            for row in log["additions"]
            for problem in row.get("routeProblems") or []
        ],
        "retirements": plan["retirements"],
        "readBack": (
            "counts from /registry/summary?view=exact; route checks from the "
            "manual response and the 500-row surface; per-id proof from the "
            "idempotent demote/reject/approve probes; the served "
            "source-registry-*.json is a published export, not the live store"
        ),
    }
    _dump(args.out / "apply-receipt.json", receipt)
    print(f"after {receipt['after']} stateHash={receipt['stateHashAfter'][:12]}")
    print(f"verified {len(log['additions'])} additions and {len(plan['retirements'])} retirements")
    print(f"receipt: {args.out / 'apply-receipt.json'}")


def _check_plan(plan: dict[str, Any], args: argparse.Namespace) -> None:
    if args.expect_additions is not None and args.expect_additions != len(plan["additions"]):
        raise SystemExit(
            f"refusing: --expect-additions {args.expect_additions} != "
            f"{len(plan['additions'])} rows in the plan"
        )
    if args.expect_retirements is not None and args.expect_retirements != len(plan["retirements"]):
        raise SystemExit(
            f"refusing: --expect-retirements {args.expect_retirements} != "
            f"{len(plan['retirements'])} rows in the plan"
        )
    refusal = apply_refusal(plan, apply=args.apply)
    if refusal:
        raise SystemExit(refusal)


def _apply_and_verify(
    args: argparse.Namespace, plan: dict[str, Any], out_ts: str, started: float
) -> int:
    log = apply_plan(args.base_url, plan, out_dir=args.out)
    problems, verification = verify(
        args.base_url,
        plan,
        log,
        out_dir=args.out,
        out_ts=out_ts,
        expect_approved=args.expect_approved,
    )
    if problems:
        print("READ-BACK FAILED")
        for problem in problems:
            print(f"  {problem}")
        return 1
    _write_receipt(args, plan, log, verification)
    print(f"elapsed {time.monotonic() - started:.1f}s")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--base-url", required=True, help="container admin origin, e.g. http://host:8877"
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument(
        "--slice", type=Path, help="slice plan with additions[].id/boardUrl and optional route"
    )
    source.add_argument(
        "--from-rows",
        type=Path,
        help="proposed registry rows; build additions from id, board URL and route fields",
    )
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--apply", action="store_true", help="write the plan")
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="re-run verification from plan.json + apply-log.json (no mutation)",
    )
    parser.add_argument("--expect-additions", type=int)
    parser.add_argument("--expect-retirements", type=int)
    parser.add_argument(
        "--expect-approved",
        type=int,
        help=("assert the approved count in the read-back; the plan prints the at-most count"),
    )
    args = parser.parse_args(argv)

    if args.verify_only:
        plan = json.loads((args.out / "plan.json").read_text(encoding="utf-8"))
        log = json.loads((args.out / "apply-log.json").read_text(encoding="utf-8"))
        problems, verification = verify(
            args.base_url,
            plan,
            log,
            out_dir=args.out,
            out_ts=_now(),
            expect_approved=args.expect_approved,
        )
        if problems:
            print("READ-BACK FAILED")
            for problem in problems:
                print(f"  {problem}")
            return 1
        _write_receipt(args, plan, log, verification)
        return 0

    if not args.slice and not args.from_rows:
        parser.error("one of --slice or --from-rows is required")
    if args.apply and (args.expect_additions is None or args.expect_retirements is None):
        parser.error("--apply requires --expect-additions and --expect-retirements")

    if args.from_rows:
        slice_payload = build_slice_from_rows(
            json.loads(args.from_rows.read_text(encoding="utf-8"))
        )
        print(f"repoint rows: {len(slice_payload['additions'])}")
    else:
        slice_payload = json.loads(args.slice.read_text(encoding="utf-8"))
    out_ts = _now()
    backup = args.out / f"backup-{out_ts}"
    started = time.monotonic()
    plan = build_plan(slice_payload, snapshot(args.base_url, backup))
    plan["backup"] = str(backup)
    print_plan(plan)
    print(f"served pre-image (not a live backup): {backup}")

    _check_plan(plan, args)

    if not args.apply:
        # plan.json records the plan that was applied; a preview must not
        # overwrite it, or --verify-only would measure against a moved state.
        _dump(args.out / "plan-preview.json", plan)
        print("dry run only; re-run with --apply and the expected counts")
        return 0
    _dump(args.out / "plan.json", plan)
    return _apply_and_verify(args, plan, out_ts, started)


if __name__ == "__main__":
    raise SystemExit(main())
