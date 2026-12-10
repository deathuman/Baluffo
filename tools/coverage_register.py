#!/usr/bin/env python3
"""Turn verified board candidates into registry rows.

Three things have to be true before a row is written, and each has a measured reason
behind it.

**Only boards whose tenant is proved.** `tools/coverage_verify.py` decides that, and
`classify` applies one rule: `collects` proves the tenant by returning rows; `empty`
proves it only when the endpoint is tenant-keyed (or a browser check proved it);
`unknown` proves nothing, whatever its reason says. A JS-rendered page names no tenant,
so it goes to review rather than register.

**Never a false 'registered'.** Rows are matched on board identity, host + tenant,
never the id string and never the studio label. One board is registered both as
"Lost Boys Interactive" and "Lost Boys Interactive (Embracer Group)", and the
registry is internally inconsistent about trailing slashes — of 2,030 active static
rows, 778 end in `/` and 1,252 do not.

**No silent partial write.** The plan is printed, its size asserted against an
expected value, and nothing is written without `--apply`. A backup goes to `_out/`
and the file is read back afterwards. A partial registry is worse than an unchanged
one, because the missing rows look absent rather than unfinished.

**The authority is SQLite.** `--registry-db` names `data/baluffo-runtime.db`; the
active/pending/rejected JSON files are compatibility exports. `--apply` with
`--registry-db` stages a new generation through `SourceRegistryRuntimeStore`, checks
the published hashes, then regenerates the exports. It refuses when the database is
not the SQLite authority, and when it would define a registry from scratch. The
database is backed up with the SQLite backup API first, so the copy includes the WAL.

Usage:
  python tools/coverage_register.py --boards _out/coverage/boards.json \\\\
      --verified _out/coverage/verified.json --registry-db data/baluffo-runtime.db  # dry run
  python tools/coverage_register.py ... --apply --expect-rows 13 --registry-db data/baluffo-runtime.db
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlparse

_ROOT_DIR = str(Path(__file__).resolve().parents[1])
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)

_TOOLS_DIR = str(Path(__file__).resolve().parent)
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

# The guardrail check this tool must satisfy before writing. Imported here rather than inside
# `apply_rows` so a missing path fails at startup with a clear name instead of mid-write.
_REPO_HEALTH_DIR = str(Path(__file__).resolve().parent / "repo_health")
if _REPO_HEALTH_DIR not in sys.path:
    sys.path.insert(0, _REPO_HEALTH_DIR)

# Past this line the imports are path-dependent by design: this tool is run from the repo
# root as `python tools/coverage_register.py`, so `sys.path` has to be prepared first.
from source_registry_duplicate_url_policy import (  # noqa: E402
    list_seed_rows_not_registrations,
)

from src.jobs.adapters.ats_signature_routing import lever_api_url  # noqa: E402
from src.jobs.common.greenhouse_identity import greenhouse_board_api_url  # noqa: E402
from src.shared.utils import now_iso  # noqa: E402
from src.source_registry_state import transition_registry_to_active  # noqa: E402

# Provenance for rows this tool registers. The boards arrive already verified by
# `coverage_verify` -- a real per-adapter fetch, three-way verdict -- so the honest actor is
# that evidence, not a discovery approval this tool never performed.
REGISTRY_REASON_COVERAGE_VERIFIED = "coverage_verified_register"
COVERAGE_REGISTER_ACTOR = "coverage_verify_register"

from coverage_board_identity import registry_identities  # noqa: E402
from coverage_registration_rule import (  # noqa: E402, I001
    DUPLICATE,
    NO_ROUTE,
    REGISTER,
    REVIEW,
    SKIP,
    bucket_rows,
    bucket_total,
    totals,
)
from coverage_registry_apply import (  # noqa: E402, I001
    SqliteApplyPlan,
    apply_rows_sqlite,
    build_sqlite_plan,
    load_registry_ids,
    load_registry_ids_from_db,
    sqlite_plan_refusal,
)


def build_rows(candidates: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Registry rows in the shape the curated tables use."""
    rows: list[dict[str, Any]] = []
    for candidate in candidates:
        adapter = str(candidate.get("adapter") or "")
        companies = list(candidate.get("companies") or [])
        studio = companies[0] if companies else str(candidate.get("tenant") or "")
        row: dict[str, Any] = {
            "name": f"{studio} ({adapter})" if studio else str(candidate.get("id")),
            "studio": studio,
            "adapter": adapter,
            "nlPriority": False,
        }
        for field in (
            "slug",
            "account",
            "board_url",
            "api_url",
            "feed_url",
            "listing_url",
            "company_id",
        ):
            value = candidate.get(field)
            if value:
                row[field] = value
        if not row.get("listing_url") and not row.get("board_url") and not row.get("api_url"):
            row["careersUrl"] = f"https://{candidate.get('host')}"
        if adapter == "workable" and not row.get("api_url"):
            # A Workable row carrying only ``account`` has no endpoint the probe or the
            # runtime can read: ``endpoint_url`` looks at api_url/feed_url/board_url/
            # listing_url, so all 29 boards probed as "missing adapter or URL" and none
            # registered. This is the runtime's own JsonFeedSpec url_template.
            account = str(candidate.get("account") or "")
            if account:
                row["api_url"] = (
                    f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true"
                )
        # Provenance for the curated-seed audit fallback: how many openings this board was
        # observed serving when the audit found it. Without it a curated row whose probe
        # reads zero has nothing to stand in for the probe, and 246 JS-rendered boards
        # would be refused as empty.
        openings = candidate.get("missingCount")
        if openings:
            row["coverageAuditOpenings"] = int(openings)
        rows.append(row)
    return rows


def select(
    candidates: Sequence[Mapping[str, Any]],
    results: Sequence[Mapping[str, Any]],
    registry_ids: Sequence[str] = (),
    no_route: Sequence[Mapping[str, Any]] = (),
) -> dict[str, list[dict[str, Any]]]:
    """Split candidates into register / review / no_route, dropping known duplicates.

    ``registry_ids`` is passed in rather than stashed on the candidates: a set on
    the row is not JSON-serialisable, and the proposed rows get written to disk.
    ``no_route`` holds the plan rows that have no provider board at all, so every input
    row lands in a named bucket and the totals add up.
    """
    known = registry_identities(registry_ids)
    return bucket_rows(
        candidates,
        results,
        no_route=no_route,
        known_identities=known,
    )


# Provider routes a repoint plan may register. A record without one of these is not a
# repoint: it is a static row with no provider board, and it stays where it is.
PLAN_ADAPTERS = frozenset(
    {
        "greenhouse",
        "lever",
        "workable",
        "teamtailor",
        "bamboohr",
        "smartrecruiters",
        "ashby",
        "workday",
        "breezy",
        "jazzhr",
        "recruitee",
        "personio",
        "pinpoint",
    }
)


def plan_candidate(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """One repoint record as a registration candidate, or None when it has no route.

    The probe records name the provider board and its tenant. This is the bridge from
    that evidence to the same candidate shape `coverage_boards` emits, so the register
    tool's verified-only gate applies to a repoint too.
    """
    adapter = str(record.get("provider") or "").strip().lower()
    tenant = str(record.get("tenant") or "").strip()
    board_url = str(record.get("boardUrl") or "").strip()
    if adapter not in PLAN_ADAPTERS or not tenant or not board_url:
        return None
    host = (urlparse(board_url).hostname or "").lower()
    candidate: dict[str, Any] = {
        "id": "",
        "adapter": adapter,
        "host": host,
        "tenant": tenant,
        "status": "new_candidate",
        "missingCount": int(record.get("jobs") or 0),
        "companies": [tenant],
        "board_url": board_url,
        "planSource": str(record.get("name") or ""),
        # Browser evidence is proof; a probe route is proved by its verdict instead.
        "tenantProof": "browser" if record.get("tenantProven") else "",
    }
    api = str(record.get("api") or "")
    if adapter == "greenhouse":
        candidate["slug"] = tenant.lower()
        candidate["api_url"] = api or greenhouse_board_api_url(tenant.lower(), host)
        candidate["id"] = f"greenhouse:slug:{tenant.lower()}"
    elif adapter == "lever":
        candidate["account"] = tenant.lower()
        candidate["api_url"] = api or lever_api_url(host, tenant.lower())
        candidate["id"] = f"lever:account:{tenant.lower()}"
    elif adapter == "workable":
        candidate["account"] = tenant.lower()
        candidate["api_url"] = api or (
            f"https://apply.workable.com/api/v1/widget/accounts/{tenant}?details=true"
        )
        candidate["id"] = f"workable:account:{tenant.lower()}"
    elif adapter == "teamtailor":
        candidate["listing_url"] = board_url
        candidate["id"] = f"teamtailor:listing_url:{board_url}"
    elif adapter == "bamboohr":
        candidate["listing_url"] = board_url
        candidate["api_url"] = api or f"https://{tenant}.bamboohr.com/careers/list"
        candidate["id"] = f"bamboohr:listing_url:{board_url}"
    elif adapter == "smartrecruiters":
        candidate["company_id"] = tenant
        candidate["api_url"] = api or (
            f"https://api.smartrecruiters.com/v1/companies/{tenant}/postings"
        )
        candidate["id"] = f"smartrecruiters:company_id:{tenant}"
    elif adapter == "ashby":
        candidate["api_url"] = api or f"https://api.ashbyhq.com/posting-api/job-board/{tenant}"
        candidate["id"] = f"ashby:board_url:{board_url}"
    elif adapter == "workday":
        candidate["listing_url"] = board_url
        candidate["id"] = f"workday:listing_url:{board_url}"
    else:
        candidate["listing_url"] = board_url
        candidate["id"] = f"{adapter}:listing_url:{board_url}"
    return candidate


def apply_overlay(
    records: Sequence[Mapping[str, Any]], overlay: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Apply the browser-checked route to every record at a matching host.

    A custom-domain Teamtailor board carries no vendor host, so the probe cannot read
    its tenant. A browser check can. The overlay is that evidence written down, keyed on
    the row's registered host. It overrides a probe route as well as filling a missing
    one: a rendered board is the stronger observation, and a probe tenant that names the
    page's chrome (for example `jobs`) must lose.
    """

    def _key(value: Any) -> str:
        return str(value or "").strip().lower().removeprefix("www.")

    by_host = {
        _key(entry.get("host")): entry
        for entry in overlay
        if isinstance(entry, Mapping) and entry.get("host")
    }
    out: list[dict[str, Any]] = []
    for record in records:
        if not isinstance(record, Mapping):
            continue
        host = _key(record.get("registeredHost"))
        # Browser evidence wins. The probe can only read the page's own markup, so a
        # custom domain defeats it; a rendered board is the stronger observation, and
        # it must be able to correct a probe tenant as well as fill a missing one.
        match = by_host.get(host)
        if match:
            record = {
                **record,
                "provider": str(match.get("provider") or ""),
                "tenant": str(match.get("tenant") or ""),
                "boardUrl": str(match.get("boardUrl") or ""),
                "api": str(match.get("api") or ""),
                "jobs": match.get("jobs", record.get("jobs")),
                "tenantProven": bool(match.get("tenantProven")),
                "overlaySource": str(match.get("source") or "browser-check"),
            }
        out.append(dict(record))
    return out


def plan_candidates(records: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Plan records that name a provider route, one candidate per board."""
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for record in records:
        if not isinstance(record, Mapping):
            continue
        candidate = plan_candidate(record)
        if candidate is None or candidate["id"] in seen:
            continue
        seen.add(candidate["id"])
        out.append(candidate)
    return out


def render(buckets: Mapping[str, Sequence[Mapping[str, Any]]], limit: int = 25) -> str:
    register = buckets.get(REGISTER) or []
    review = buckets.get(REVIEW) or []
    skip = buckets.get(SKIP) or []
    no_route = buckets.get(NO_ROUTE) or []
    duplicate = buckets.get(DUPLICATE) or []
    total = len(register) + len(review) + len(skip) + len(no_route) + len(duplicate)
    lines = [
        f"  register  : {len(register):>3} boards  {sum(int(b.get('openings') or 0) for b in register):>5} openings  (tenant proved)",
        f"  review    : {len(review):>3} boards  (tenant not proved)",
        f"  skip      : {len(skip):>3} boards  (empty under an older policy)",
        f"  no_route  : {len(no_route):>3} boards  (no provider board to register)",
        f"  duplicate : {len(duplicate):>3} boards  (already covered)",
        f"  total     : {total:>3} rows",
        "",
        f"{'openings':>8} {'adapter':<16} id",
        "-" * 100,
    ]
    for row in register[:limit]:
        lines.append(
            f"{int(row.get('openings') or 0):>8} {str(row.get('adapter')):<16} {str(row.get('id'))[:62]}"
        )
    if len(register) > limit:
        lines.append(f"  ... and {len(register) - limit} more")
    if review:
        lines += ["", "review rows:"]
        for row in review[:limit]:
            lines.append(
                f"  {str(row.get('id'))[:58]} — {str(row.get('decisionReason') or 'no verdict')[:70]}"
            )
    if no_route:
        lines += ["", "no_route rows:"]
        for row in no_route[:limit]:
            lines.append(
                f"  {str(row.get('name'))[:62]} — {str(row.get('decision') or 'no_provider_route')}"
            )
    if duplicate:
        # Named, not just counted: the operator has to see which verified boards are
        # already registered before deciding to apply the rest.
        lines += ["", "duplicate rows (already registered, not written):"]
        for row in duplicate[:limit]:
            lines.append(
                f"  {str(row.get('id'))[:62]} — "
                f"{str(row.get('decisionReason') or 'already covered')}"
            )
    return "\n".join(lines)


def render_sqlite_plan(plan: SqliteApplyPlan, backup_dir: Path) -> str:
    """What `--apply` will publish, and why it would refuse, in one block."""
    counts = plan.counts()
    lines = [
        f"  store      : sqlite  {plan.db_path}",
        f"  mode       : {plan.authority_mode or 'unknown'}",
        f"  generation : {plan.generation or '(none published)'}",
        f"  seed from  : {plan.seed_source}  (active {counts.active}, "
        f"pending {counts.pending}, rejected {counts.rejected}, "
        f"tombstones {counts.tombstones})",
        f"  add        : {len(plan.added):>3} rows to active",
        f"  skip       : {len(plan.skipped):>3} rows  (already registered or tombstoned)",
        f"  after      : active {plan.after_active}",
        f"  backup     : {backup_dir}/<database name>.<UTC stamp>/  (database + export copies)",
    ]
    refusal = sqlite_plan_refusal(plan)
    if refusal:
        lines += ["", f"  REFUSED: {refusal}"]
    return "\n".join(lines)


def build_registration_row(candidate: Mapping[str, Any]) -> dict[str, Any]:
    """Turn a coverage candidate into a row that is actually a registration.

    Candidates arrive from ``coverage_boards`` carrying evidence fields and no state. Written
    unchanged they load, count, and collect nothing: ``_infer_registry_state`` reads a missing
    ``registryState`` as ``pending``, and pending rows are not watched. That is how 27 verified
    boards ended up in the seed looking registered while fetching zero.

    The state is stamped through the repo's own transition, so provenance is real rather than
    invented here. ``coverage_register`` has no approval opinion of its own -- it is handed
    boards that ``coverage_verify`` already ran a real fetch for -- so the actor says exactly
    that rather than claiming a discovery approval it did not perform.
    """
    row = {k: v for k, v in candidate.items() if not str(k).startswith("_")}
    # Candidate bookkeeping has no meaning in a registry row and would read as evidence.
    for field in (
        "decision",
        "decisionReason",
        "missingCount",
        "sampleTitles",
        "status",
        "companies",
        "tenantProof",
        "planSource",
        "openings",
        "host",
    ):
        row.pop(field, None)

    if str(row.get("adapter") or "") == "workable" and not row.get("api_url"):
        # A Workable row carrying only ``account`` has no endpoint the probe or the
        # runtime can read: ``endpoint_url`` looks at api_url/feed_url/board_url/
        # listing_url, so account-only rows probe as "missing adapter or URL" and none
        # register. This is the runtime's own JsonFeedSpec url_template.
        account = str(row.get("account") or "")
        if account:
            row["api_url"] = (
                f"https://apply.workable.com/api/v1/widget/accounts/{account}?details=true"
            )

    board_id = str(candidate.get("_id") or candidate.get("id") or "").strip()
    if board_id:
        row["id"] = board_id

    # A repoint candidate names its studio in `companies` or `tenant`, not `company`.
    # Without this fallback the row is written with no `name` and no `studio`, and the
    # Admin source table shows a blank line for a board that collects.
    company = str(row.get("company") or "").strip()
    if not company:
        companies = candidate.get("companies") or []
        company = str(companies[0] if companies else candidate.get("tenant") or "").strip()
    if company:
        if not str(row.get("studio") or "").strip():
            row["studio"] = company
        if not str(row.get("name") or "").strip():
            row["name"] = f"{company} ({row.get('adapter') or 'board'})"

    return cast(
        dict[str, Any],
        transition_registry_to_active(
            row,
            reason=REGISTRY_REASON_COVERAGE_VERIFIED,
            actor=COVERAGE_REGISTER_ACTOR,
            at=now_iso(),
        ),
    )


def apply_rows(registry_path: Path, rows: Sequence[Mapping[str, Any]], backup_dir: Path) -> int:
    """Append rows to the registry, backing up first and reading back after.

    Every row is built and validated as a *registration* before anything is written, using the
    same check the repo guardrail runs on the committed seed
    (``list_seed_rows_not_registrations``). It is imported rather than restated so the tool
    and the gate cannot drift apart -- this function is how such rows get in, so it owes the
    standard the gate enforces on them afterwards.
    """
    prepared = [build_registration_row(row) for row in rows]
    failures = list_seed_rows_not_registrations(prepared)
    if failures:
        raise SystemExit(
            f"refusing to write {len(failures)} row(s) that are not registrations; the "
            f"committed seed would fail the guardrail:\n  "
            + "\n  ".join(str(message) for message in failures[:5])
        )

    backup_dir.mkdir(parents=True, exist_ok=True)
    backup = backup_dir / registry_path.name
    shutil.copy2(registry_path, backup)

    raw = json.loads(registry_path.read_text(encoding="utf-8"))
    existing = raw if isinstance(raw, list) else list(raw.get("rows") or [])
    existing_ids = {str(row.get("id")) for row in existing if isinstance(row, Mapping)}

    added = 0
    for row in prepared:
        board_id = str(row.get("id") or "")
        if not board_id or board_id in existing_ids:
            continue
        existing.append(row)
        existing_ids.add(board_id)
        added += 1

    registry_path.write_text(
        json.dumps(existing, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    # Read back rather than trusting the write.
    readback = json.loads(registry_path.read_text(encoding="utf-8"))
    readback_ids = {str(r.get("id")) for r in readback if isinstance(r, Mapping)}
    wanted = {str(row.get("id")) for row in prepared if row.get("id")}
    missing = wanted - readback_ids
    if missing:
        raise SystemExit(
            f"read-back found {len(missing)} rows absent after write: {sorted(missing)[:5]}"
        )
    print(f"backup: {backup}")
    print(f"added {added} rows to {registry_path} (registry now {len(readback)} rows)")
    return added


def _write_boards(
    path: Path,
    boards: Sequence[Mapping[str, Any]],
    no_route: Sequence[Mapping[str, Any]],
    *,
    buckets: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    partial: bool = False,
) -> None:
    """Write the board list, and the buckets when verify has already run.

    `rowCount` and `totalRows` come from the same bucket object, so an adapter-filtered
    run cannot claim 30 rows while its buckets hold 12.
    """
    payload: dict[str, Any] = {
        "candidates": list(boards),
        "no_route": list(no_route),
        "rowCount": len(boards) + len(no_route),
        "partial": partial,
    }
    if buckets is not None:
        payload["buckets"] = buckets
        payload["totals"] = totals(buckets)
        payload["totalRows"] = bucket_total(buckets)
        payload["rowCount"] = bucket_total(buckets)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--boards", type=Path, help="boards.json")
    parser.add_argument(
        "--from-plan",
        type=Path,
        help="repoint probe JSON; its provider records become the boards to register",
    )
    parser.add_argument("--boards-out", type=Path, help="write the plan-built boards.json here")
    parser.add_argument(
        "--overlay",
        type=Path,
        help="browser-checked provider/tenant rows to fill records the probe left static",
    )
    parser.add_argument("--verified", type=Path, help="verified.json")
    parser.add_argument(
        "--registry", type=Path, help="registry json to read and, with --apply, write"
    )
    parser.add_argument(
        "--registry-db",
        type=Path,
        help=(
            "SQLite registry authority: the dedupe source and, with --apply, the write "
            "target (preferred over the JSON export)"
        ),
    )
    parser.add_argument("--out", type=Path, help="where to write proposed rows (dry run)")
    parser.add_argument(
        "--backup-dir",
        type=Path,
        default=Path("_out/coverage/registry-backups"),
        help="where --apply copies the database, its exports and a JSON registry first",
    )
    parser.add_argument("--apply", action="store_true", help="actually write to the registry")
    parser.add_argument(
        "--expect-rows",
        type=int,
        help="assert the register count before writing; abort on mismatch",
    )
    parser.add_argument("--adapter", help="only consider this adapter")
    parser.add_argument("--show", type=int, default=25)
    args = parser.parse_args(argv)

    if args.from_plan:
        raw = json.loads(args.from_plan.read_text(encoding="utf-8"))
        records = raw if isinstance(raw, list) else raw.get("records") or []
        if args.overlay:
            overlay_raw = json.loads(args.overlay.read_text(encoding="utf-8"))
            overlay = (
                overlay_raw if isinstance(overlay_raw, list) else overlay_raw.get("boards") or []
            )
            records = apply_overlay(records, overlay)
            print(f"overlay: {len(overlay)} browser-checked row(s) applied")
        boards = plan_candidates(records)
        no_route = [
            {
                "id": str(r.get("name") or ""),
                "name": str(r.get("name") or ""),
                "decision": str(r.get("decision") or "no_provider_route"),
                "decisionReason": "no provider board in the plan evidence",
            }
            for r in records
            if isinstance(r, Mapping) and plan_candidate(r) is None
        ]
        print(f"plan: {len(records)} record(s) -> {len(boards)} provider board(s)")
        if no_route:
            print(f"  no_route: {len(no_route)} record(s) have no provider board")
        if args.boards_out and not args.verified:
            _write_boards(args.boards_out, boards, no_route)
            print(f"boards written to {args.boards_out} (not applied)")
    elif args.boards:
        raw_boards = json.loads(args.boards.read_text(encoding="utf-8"))
        boards = raw_boards["candidates"]
        no_route = list(raw_boards.get("no_route") or [])
    else:
        raise SystemExit("one of --boards or --from-plan is required")
    if not args.verified:
        if args.boards_out:
            print("board list written; re-run with --verified to select rows")
            return 0
        raise SystemExit("--verified is required to select rows")
    results = json.loads(args.verified.read_text(encoding="utf-8"))["results"]
    registry_ids = load_registry_ids(args.registry) | load_registry_ids_from_db(args.registry_db)
    registry_source = args.registry_db or args.registry
    print(
        f"known identities: {len(registry_identities(registry_ids))} "
        f"(from {registry_source if registry_source else 'no registry source'})"
    )
    if not registry_ids:
        print(
            "WARNING: dedupe is inert. Pass --registry-db (the SQLite authority) or "
            "--registry before any apply."
        )

    candidates = [c for c in boards if c.get("status") == "new_candidate"]
    if args.adapter:
        candidates = [c for c in candidates if str(c.get("adapter")) == args.adapter]

    buckets = select(candidates, results, registry_ids, no_route=no_route)
    register_rows = [{**r, "_id": r["id"]} for r in buckets["register"]]
    print(render(buckets, limit=args.show))
    if args.boards_out:
        _write_boards(
            args.boards_out,
            candidates,
            no_route,
            buckets=buckets,
            partial=bool(args.adapter),
        )
        print(
            f"boards written to {args.boards_out} with buckets "
            f"({bucket_total(buckets)} rows; not applied)"
        )

    # Preview exactly what `--apply` will prepare and validate: the same builder, so the
    # operator reviews the stamped registration rather than a candidate-shaped shadow of
    # it (that drift is how the first 0.3.011 run previewed rows it never wrote that way).
    proposed = [build_registration_row(row) for row in register_rows]
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(
            json.dumps(
                {
                    "rows": proposed,
                    "buckets": buckets,
                    "totals": totals(buckets),
                    "totalRows": bucket_total(buckets),
                    "partial": bool(args.adapter),
                },
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        print(f"proposed rows written to {args.out} (not applied)")

    if args.registry_db:
        print()
        print("sqlite authority plan (what --apply will publish):")
        print(render_sqlite_plan(build_sqlite_plan(args.registry_db, proposed), args.backup_dir))

    if buckets["skip"]:
        print(
            "note: verified-empty boards are skipped by policy; they are not registered "
            "until they post openings"
        )

    if not args.apply:
        print("\ndry run: nothing written. Re-run with --apply to write.")
        return 0

    if args.registry_db:
        apply_rows_sqlite(
            args.registry_db,
            register_rows,
            args.backup_dir,
            expect_rows=args.expect_rows,
        )
        return 0
    if not args.registry:
        raise SystemExit(
            "one of --registry-db (the SQLite authority) or --registry <json export> is "
            "required with --apply. Nothing was written."
        )
    if not registry_ids:
        raise SystemExit(
            "refusing --apply with an empty dedupe set: the registry source was missing or "
            "empty, so duplicates cannot be detected"
        )
    if args.expect_rows is not None and len(register_rows) != args.expect_rows:
        raise SystemExit(
            f"expected {args.expect_rows} registerable rows, found {len(register_rows)}; refusing to write"
        )
    print(
        "note: --registry writes the JSON export. With sourceRegistry=sqlite the "
        "authority is --registry-db; an export write is drift, not a registration."
    )
    apply_rows(args.registry, register_rows, args.backup_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
