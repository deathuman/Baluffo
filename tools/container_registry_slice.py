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
the backup pre-image and never used to decide what the live registry holds.
Counts come from the exact summary, and per-id proof is the idempotent probe
returning zero. The row surfaces hold 500 rows per bucket, so a row missing
from them proves nothing: every retirement id goes to the API regardless.

Usage::

    python tools/container_registry_slice.py --base-url http://host:8877 \\
        --slice _out/container-slice/slice.json
    # prints the plan; add --apply with the expected counts to write
"""

from __future__ import annotations

import argparse
import json
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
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


def snapshot(base_url: str, directory: Path) -> dict[str, Any]:
    """Capture the backup pre-image and the live read surfaces."""
    directory.mkdir(parents=True, exist_ok=True)
    summary = _request(base_url, "/registry/summary?view=exact")
    _dump(directory / "summary.json", summary)
    # Published snapshot: a restorable pre-image, not a live view. A container
    # may not serve it; the live surfaces below are what the plan reads.
    for bucket in BUCKETS:
        try:
            rows = _request(base_url, f"/source-registry-{bucket}.json", timeout=120)
        except SystemExit:
            rows = []
        published = [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
        _dump(directory / f"published-{bucket}.json", published, indent=1)
    table = _request(
        base_url, "/registry/sources?buckets=active,pending,rejected&limitPerBucket=500"
    )
    _dump(directory / "table-500.json", table)
    conflicts = [
        row
        for row in (_request(base_url, "/registry/conflicts?view=full").get("conflicts") or [])
        if isinstance(row, dict)
    ]
    _dump(directory / "conflicts.json", conflicts)
    return {
        "summary": summary.get("summary") or {},
        "table": (table.get("sources") or {}) if isinstance(table, dict) else {},
        "conflicts": conflicts,
    }


def _bucket_ids(snap: dict[str, Any], bucket: str) -> set[str]:
    """Ids the live surfaces show in a bucket (both surfaces are capped)."""
    ids = {
        str(row.get("id") or "")
        for row in (snap.get("table") or {}).get(bucket) or []
        if isinstance(row, dict)
    }
    for conflict in snap.get("conflicts") or []:
        for row in conflict.get("rows") or []:
            if str(row.get("registryState") or "").strip().lower() == bucket:
                ids.add(str(row.get("id") or ""))
    ids.discard("")
    return ids


def build_plan(slice_payload: dict[str, Any], snap: dict[str, Any]) -> dict[str, Any]:
    """Resolve the slice against the live surfaces.

    ``seen`` marks an addition the live row surfaces show, so the operator sees
    which manual adds will likely come back as duplicates. The surfaces hold 500
    rows per bucket, so this is a hint, not a decision: the apply sends every
    addition anyway and the duplicate is caught from the response id.
    """
    seen = (
        _bucket_ids(snap, "active") | _bucket_ids(snap, "pending") | _bucket_ids(snap, "rejected")
    )
    additions: list[dict[str, Any]] = []
    for item in slice_payload.get("additions") or []:
        if not (isinstance(item, dict) and item.get("id")):
            continue
        source_id = str(item["id"])
        additions.append(
            {
                "id": source_id,
                "url": str(item.get("boardUrl") or ""),
                "seen": source_id in seen,
            }
        )
    raw_retirements = list(slice_payload.get("retirements") or [])
    retirements = [item.strip() for item in raw_retirements if isinstance(item, str)]
    if len(retirements) != len(raw_retirements):
        raise SystemExit("slice retirements must be id strings")
    return {
        "additions": additions,
        "retirements": retirements,
        "before": {
            "active": int(snap["summary"].get("activeCount") or 0),
            "pending": int(snap["summary"].get("pendingCount") or 0),
            "rejected": int(snap["summary"].get("rejectedCount") or 0),
            "stateHash": str(snap["summary"].get("stateHash") or ""),
        },
    }


def print_plan(plan: dict[str, Any]) -> None:
    before = plan["before"]
    seen = sum(1 for item in plan["additions"] if item["seen"])
    print(
        f"CONTAINER active={before['active']} pending={before['pending']} "
        f"rejected={before['rejected']} stateHash={before['stateHash'][:12]}"
    )
    print(f"ADD ({len(plan['additions'])}) seen-in-surface={seen}")
    for item in plan["additions"]:
        mark = "seen" if item["seen"] else "not seen"
        print(f"  [{mark}] {item['id']}  <- {item['url']}")
    print(f"RETIRE ({len(plan['retirements'])})")
    for retirement in plan["retirements"]:
        print(f"  {retirement}")


def apply_plan(base_url: str, plan: dict[str, Any], *, out_dir: Path) -> dict[str, Any]:
    log: dict[str, Any] = {"additions": []}

    resolved: list[str] = []
    for item in plan["additions"]:
        result = _request(base_url, "/sources/manual", payload={"url": item["url"]})
        status = str(result.get("status") or "")
        resolved_id = str(result.get("sourceId") or "")
        log["additions"].append(
            {"expectedId": item["id"], "status": status, "resolvedId": resolved_id}
        )
        if status not in {"added", "duplicate"}:
            print(f"  manual {item['id']}: {status} {result.get('message') or ''}")
            continue
        if resolved_id and resolved_id != item["id"]:
            # Inference produced a different identity (typically a static row
            # instead of the provider board), which is the duplicate this slice
            # exists to remove. Undo our own add and refuse the approval.
            print(f"  manual {item['id']}: resolved as {resolved_id}; refusing")
            log["additions"][-1]["status"] = "id-mismatch"
            if status == "added":
                _request(base_url, "/registry/delete", payload={"ids": [resolved_id]})
            continue
        resolved.append(resolved_id or item["id"])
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


def verify(
    base_url: str, plan: dict[str, Any], log: dict[str, Any], *, out_dir: Path, out_ts: str
) -> tuple[list[str], dict[str, Any]]:
    problems: list[str] = []
    after = snapshot(base_url, out_dir / f"after-{out_ts}")
    after_summary = after["summary"]
    before = plan["before"]
    approved = int(log.get("approved") or 0)
    demoted = int(log.get("demoted") or 0)
    rejected = int(log.get("rejected") or 0)
    added = sum(1 for row in log["additions"] if row["status"] == "added")
    expected = {
        "active": before["active"] - demoted + approved,
        "pending": before["pending"] + demoted + added - approved - rejected,
        "rejected": before["rejected"] + rejected,
    }
    actual = {
        "active": int(after_summary.get("activeCount") or 0),
        "pending": int(after_summary.get("pendingCount") or 0),
        "rejected": int(after_summary.get("rejectedCount") or 0),
    }
    if expected != actual:
        problems.append(f"bucket counts {actual} != expected {expected}")
    if str(after_summary.get("stateHash") or "") == before["stateHash"]:
        problems.append("stateHash unchanged after apply")
    # A duplicate may already have been active, so approval can move more rows
    # than this run added; it must never move fewer.
    if approved < added:
        problems.append(f"approved {approved} < {added} rows added by this run")

    # Idempotent, id-scoped probes: each must move nothing.
    probes = (
        ("/registry/demote-active", "demoted", plan["retirements"]),
        ("/registry/reject", "rejected", plan["retirements"]),
        (
            "/registry/approve",
            "approved",
            [row["resolvedId"] or row["expectedId"] for row in log["additions"]],
        ),
    )
    for path, key, ids in probes:
        if not ids:
            continue
        again = _request(base_url, path, payload={"ids": ids})
        if int(again.get(key) or 0) != 0:
            problems.append(f"{path} probe moved {again.get(key)} rows")
    still_active = [rid for rid in plan["retirements"] if rid in _bucket_ids(after, "active")]
    if still_active:
        problems.append(f"retired ids still in active surface: {still_active}")
    for row in log["additions"]:
        if row["status"] not in {"added", "duplicate"}:
            problems.append(f"{row['expectedId']}: manual status {row['status']}")

    verification = {
        "expected": expected,
        "actual": actual,
        "stateHashBefore": before["stateHash"],
        "stateHashAfter": str(after_summary.get("stateHash") or ""),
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
        "slice": str(args.slice),
        "backup": plan["backup"],
        "before": plan["before"],
        "after": verification["actual"],
        "stateHashAfter": verification["stateHashAfter"],
        "additions": log["additions"],
        "retirements": plan["retirements"],
        "readBack": (
            "counts from /registry/summary?view=exact; per-id proof from the "
            "idempotent demote/reject/approve probes; the served "
            "source-registry-*.json is a published snapshot a mutation does not "
            "refresh, so it is the backup pre-image only"
        ),
    }
    _dump(args.out / "apply-receipt.json", receipt)
    print(f"after {receipt['after']} stateHash={receipt['stateHashAfter'][:12]}")
    print(f"verified {len(log['additions'])} additions and {len(plan['retirements'])} retirements")
    print(f"receipt: {args.out / 'apply-receipt.json'}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--base-url", required=True, help="container admin origin, e.g. http://host:8877"
    )
    parser.add_argument(
        "--slice", type=Path, required=True, help="slice plan with additions[].id/boardUrl"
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
    args = parser.parse_args(argv)

    if args.verify_only:
        plan = json.loads((args.out / "plan.json").read_text(encoding="utf-8"))
        log = json.loads((args.out / "apply-log.json").read_text(encoding="utf-8"))
        problems, verification = verify(args.base_url, plan, log, out_dir=args.out, out_ts=_now())
        if problems:
            print("READ-BACK FAILED")
            for problem in problems:
                print(f"  {problem}")
            return 1
        _write_receipt(args, plan, log, verification)
        return 0

    slice_payload = json.loads(args.slice.read_text(encoding="utf-8"))
    out_ts = _now()
    backup = args.out / f"backup-{out_ts}"
    started = time.monotonic()
    plan = build_plan(slice_payload, snapshot(args.base_url, backup))
    plan["backup"] = str(backup)
    print_plan(plan)
    print(f"backup: {backup}")

    if not args.apply:
        # plan.json records the plan that was applied; a preview must not
        # overwrite it, or --verify-only would measure against a moved state.
        _dump(args.out / "plan-preview.json", plan)
        print("dry run only; re-run with --apply and the expected counts")
        return 0
    _dump(args.out / "plan.json", plan)

    if args.expect_additions != len(plan["additions"]):
        raise SystemExit(
            f"refusing apply: --expect-additions {args.expect_additions} != "
            f"{len(plan['additions'])}"
        )
    if args.expect_retirements != len(plan["retirements"]):
        raise SystemExit(
            f"refusing apply: --expect-retirements {args.expect_retirements} != "
            f"{len(plan['retirements'])}"
        )

    log = apply_plan(args.base_url, plan, out_dir=args.out)
    problems, verification = verify(args.base_url, plan, log, out_dir=args.out, out_ts=out_ts)
    if problems:
        print("READ-BACK FAILED")
        for problem in problems:
            print(f"  {problem}")
        return 1
    _write_receipt(args, plan, log, verification)
    print(f"elapsed {time.monotonic() - started:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
