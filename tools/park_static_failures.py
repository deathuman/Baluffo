"""Stamp state rows ahead of a run: park static failures, or schedule a no-jobs recheck.

Two state-only backfills share this tool because they share the same discipline: print
the plan, assert its size with ``--expect-count``, require ``--apply``, back up first,
read back after writing.

**Park.** The gate lives in ``src/jobs/state_source_records.py``
(``static_circuit_breaker_policy``): six failures, seven days, reported as ``excluded``
with ``circuit_breaker_active_until:<iso>``. It only stamps the timestamp when a failure
is applied, so rows already at 6+ consecutive failures would pay one more full fetch
before they park. This tool stamps them ahead of the next run.

**No-jobs recheck.** A board that answered and kept nothing is not a failure, so the
circuit breaker never covers it and it returns on every run. ``--schedule-no-jobs`` stamps
``nextCheckAt`` so the incremental cache skips it until the window ends, and the skip is
reported as ``excluded`` with ``no_jobs_recheck_due_later``.

**Due list.** ``--list-due`` prints the parked rows whose recheck window has arrived. It
is read-only: a due row goes to a probe list, and only a passing adapter fetch revives
it.

    python tools/park_static_failures.py --state data/jobs-source-state.json
    python tools/park_static_failures.py --state data/jobs-source-state.json \\
        --expect-count 541 --apply
    python tools/park_static_failures.py --state data/jobs-source-state.json \\
        --schedule-no-jobs --recheck-days 7 --expect-count 227 --apply
    python tools/park_static_failures.py --state data/jobs-source-state.json \\
        --list-due --due-after-days 30 --out _out/park-due.json
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.jobs.common.datetime_utils import parse_datetime  # noqa: E402
from src.jobs.state_source_records import (  # noqa: E402
    FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES,
    STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES,
    STATIC_CIRCUIT_BREAKER_MIN_FAILURES,
    fetch_failure_retirement_policy,
    read_source_state,
    select_fetch_failure_retirement_candidates,
    write_source_state,
)
from src.source_registry_authority_apply import (  # noqa: E402
    apply_registry_retirement_delta_to_authority,
    load_registry_read_view,
)
from src.source_registry_io import (  # noqa: E402
    load_json_array,
    save_json_atomic,
    save_registry_state_atomic,
)
from src.source_registry_state import (  # noqa: E402
    is_hidden_from_default,
    transition_fetch_failure_retire,
)
from src.storage.baluffo_store import DEFAULT_DB_NAME  # noqa: E402

DEFAULT_DAYS = STATIC_CIRCUIT_BREAKER_MIN_COOLDOWN_MINUTES // (24 * 60)
DEFAULT_NO_JOBS_RECHECK_DAYS = 7
DEFAULT_DUE_AFTER_DAYS = 30


def select_candidates(
    state_rows: dict[str, dict[str, Any]],
    *,
    min_failures: int = STATIC_CIRCUIT_BREAKER_MIN_FAILURES,
    days: int = DEFAULT_DAYS,
    now: datetime | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Return ({source name: new quarantinedUntilAt}, {source name: skip reason})."""
    clock = now or datetime.now(UTC)
    new_until = (clock + timedelta(days=max(1, int(days)))).isoformat()
    planned: dict[str, str] = {}
    skipped: dict[str, str] = {}
    for name, entry in state_rows.items():
        if not str(name).startswith("static_source::"):
            skipped[name] = "not_static"
            continue
        if not isinstance(entry, dict):
            skipped[name] = "not_a_row"
            continue
        if str(entry.get("lastStatus") or "").lower() != "error":
            skipped[name] = "not_error"
            continue
        if int(entry.get("consecutiveFailures") or 0) < int(min_failures):
            skipped[name] = "below_threshold"
            continue
        existing = str(entry.get("quarantinedUntilAt") or "")
        if existing:
            try:
                if datetime.fromisoformat(existing) >= datetime.fromisoformat(new_until):
                    skipped[name] = "already_quarantined_longer"
                    continue
            except ValueError:
                pass
        planned[name] = new_until
    return planned, skipped


def select_no_jobs_recheck(
    state_rows: dict[str, dict[str, Any]],
    *,
    days: int = DEFAULT_NO_JOBS_RECHECK_DAYS,
    now: datetime | None = None,
) -> tuple[dict[str, str], dict[str, str]]:
    """Return ({source name: nextCheckAt}, {source name: skip reason}) for zero-kept rows.

    Only a successful fetch with no kept jobs qualifies. A failed row stays on the
    failure path, and a row that kept jobs is being fetched for its own sake.
    """
    clock = now or datetime.now(UTC)
    new_at = (clock + timedelta(days=max(1, int(days)))).isoformat()
    planned: dict[str, str] = {}
    skipped: dict[str, str] = {}
    for name, entry in state_rows.items():
        if not isinstance(entry, dict):
            skipped[name] = "not_a_row"
            continue
        if str(entry.get("lastStatus") or "").lower() != "ok":
            skipped[name] = "not_ok"
            continue
        if int(entry.get("lastKeptCount") or 0) > 0:
            skipped[name] = "kept_jobs"
            continue
        if int(entry.get("consecutiveFailures") or 0) > 0:
            skipped[name] = "has_failures"
            continue
        existing = parse_datetime(entry.get("nextCheckAt"))
        scheduled = parse_datetime(new_at)
        if existing and scheduled and existing >= scheduled:
            skipped[name] = "already_scheduled_later"
            continue
        planned[name] = new_at
    return planned, skipped


def select_due_for_recheck(
    state_rows: dict[str, dict[str, Any]],
    *,
    due_after_days: int = DEFAULT_DUE_AFTER_DAYS,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Parked rows whose recheck window has arrived, oldest failure first.

    A parked row with no readable failure time is due: it cannot prove it is recent, and
    the list is a probe queue rather than a revival.
    """
    clock = now or datetime.now(UTC)
    cutoff = clock - timedelta(days=max(1, int(due_after_days)))
    due: list[dict[str, Any]] = []
    for name, entry in state_rows.items():
        if not isinstance(entry, dict):
            continue
        quarantined = str(entry.get("quarantinedUntilAt") or "")
        if not quarantined:
            continue
        last_failure = parse_datetime(entry.get("lastFailureAt"))
        if last_failure and last_failure > cutoff:
            continue
        due.append(
            {
                "name": name,
                "lastFailureAt": entry.get("lastFailureAt") or "",
                "quarantinedUntilAt": quarantined,
                "consecutiveFailures": int(entry.get("consecutiveFailures") or 0),
                "lastError": str(entry.get("lastError") or "")[:200],
            }
        )
    due.sort(key=lambda row: str(row.get("lastFailureAt") or ""))
    return due


def _backup_state(state_path: Path, *, backup_dir: Path) -> Path:
    backup_dir = Path(backup_dir)
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    # The state may live as plain JSON or as its gzip-backed sibling; the writer
    # picks whichever storage is active, so back up every file that exists.
    candidates = [state_path, state_path.with_suffix(state_path.suffix + ".gz")]
    backup_path = backup_dir / f"jobs-source-state.{stamp}.json"
    for candidate in candidates:
        if candidate.exists():
            suffix = ".json.gz" if candidate.suffix == ".gz" else ".json"
            shutil.copy2(candidate, backup_dir / f"jobs-source-state.{stamp}{suffix}")
    return backup_path


def apply_state_fields(
    state_path: Path,
    planned: dict[str, dict[str, Any]],
    *,
    backup_dir: Path,
) -> Path:
    """Back up, write the planned fields through the state writer, then read back."""
    rows = read_source_state(Path(state_path))
    missing = sorted(name for name in planned if name not in rows)
    if missing:
        raise SystemExit(f"{len(missing)} planned row(s) missing from the file, e.g. {missing[0]}")

    backup_path = _backup_state(Path(state_path), backup_dir=backup_dir)
    for name, fields in planned.items():
        rows[name].update(fields)
    write_source_state(Path(state_path), rows)

    readback = read_source_state(Path(state_path))
    applied = sum(
        1
        for name, fields in planned.items()
        if all(readback.get(name, {}).get(key) == value for key, value in fields.items())
    )
    if applied != len(planned):
        raise SystemExit(f"read-back mismatch: applied {applied} of {len(planned)}")
    return backup_path


def apply_backfill(state_path: Path, planned: dict[str, str], *, backup_dir: Path) -> Path:
    """Back up, stamp ``quarantinedUntilAt``, then read back (the park path)."""
    return apply_state_fields(
        state_path,
        {name: {"quarantinedUntilAt": until} for name, until in planned.items()},
        backup_dir=backup_dir,
    )


def _print_reasons(skipped: dict[str, str]) -> None:
    reasons = {
        reason: list(skipped.values()).count(reason) for reason in sorted(set(skipped.values()))
    }
    print("skipped:", reasons)


def _registry_retirement_counts(view: dict[str, Any]) -> dict[str, int]:
    pending = [row for row in view.get("pending") or [] if isinstance(row, dict)]
    return {
        "activeSourceCount": len(
            [row for row in view.get("active") or [] if isinstance(row, dict)]
        ),
        "pendingCount": len(pending),
        "hiddenPendingCount": sum(1 for row in pending if is_hidden_from_default(row)),
        "rejectedCount": len([row for row in view.get("rejected") or [] if isinstance(row, dict)]),
    }


def _backup_retire_files(
    *,
    state_path: Path,
    active_path: Path,
    pending_path: Path,
    rejected_path: Path,
    backup_dir: Path,
) -> Path:
    """Back up state, registry JSON exports (including gzip), and the SQLite DB."""
    backup_dir = Path(backup_dir)
    backup_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    copied: list[dict[str, str]] = []

    def copy_if_exists(label: str, candidate: Path) -> None:
        if not candidate.exists():
            return
        destination = backup_dir / f"{stamp}-{candidate.name}"
        shutil.copy2(candidate, destination)
        copied.append({"label": label, "source": str(candidate), "backup": str(destination)})

    for label, path in (
        ("state", state_path),
        ("registry_active", active_path),
        ("registry_pending", pending_path),
        ("registry_rejected", rejected_path),
        ("registry_tombstones", active_path.with_name("source-registry-tombstones.json")),
    ):
        copy_if_exists(label, path)
        copy_if_exists(f"{label}_gzip", Path(str(path) + ".gz"))
    data_dir = active_path.resolve().parent
    for suffix in ("", "-wal", "-shm"):
        copy_if_exists(
            "sqlite_registry_db",
            data_dir / f"{DEFAULT_DB_NAME}{suffix}",
        )
    manifest = backup_dir / f"registry-retirement-backup.{stamp}.json"
    manifest.write_text(
        json.dumps(
            {
                "createdAt": datetime.now(UTC).isoformat(),
                "statePath": str(state_path),
                "activePath": str(active_path),
                "pendingPath": str(pending_path),
                "rejectedPath": str(rejected_path),
                "files": copied,
            },
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    return manifest


def _run_retire_stuck(args: argparse.Namespace, rows: dict[str, dict[str, Any]]) -> int:
    state_path = Path(args.state)
    active_path = (
        Path(args.registry_active)
        if args.registry_active
        else state_path.with_name("source-registry-active.json")
    )
    pending_path = (
        Path(args.registry_pending)
        if args.registry_pending
        else state_path.with_name("source-registry-pending.json")
    )
    rejected_path = (
        Path(args.registry_rejected)
        if args.registry_rejected
        else state_path.with_name("source-registry-rejected.json")
    )
    cooldown_minutes = max(1, int(args.days)) * 24 * 60
    policy = fetch_failure_retirement_policy(
        "static_source::",
        failures=args.min_failures,
        cooldown_minutes=cooldown_minutes,
    )
    print(f"registry: active={active_path} pending={pending_path} rejected={rejected_path}")
    view_before, authority_before = load_registry_read_view(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        source_state_payload={"sources": rows},
        load_json_array=load_json_array,
    )
    active_rows = [dict(row) for row in view_before.get("active") or [] if isinstance(row, dict)]
    candidates, skipped = select_fetch_failure_retirement_candidates(
        active_rows,
        rows,
        failures=args.min_failures,
        cooldown_minutes=cooldown_minutes,
    )
    print(
        "retire policy: reason=fetch_failure_retire "
        f"threshold={policy['circuitBreakerThreshold']}+1 effective={policy['retirementThreshold']} "
        f"cooldown={policy['circuitBreakerCooldownMinutes']}min "
        f"minQuarantine={FETCH_FAILURE_RETIREMENT_MIN_QUARANTINE_MINUTES}min"
    )
    print(
        f"plan: {len(candidates)} active source(s) at or above {policy['retirementThreshold']} "
        "failures move to hidden pending"
    )
    _print_reasons(skipped)
    for candidate in candidates[:5]:
        print(
            f"  {candidate['sourceId']}  failures={candidate['evidence']['consecutiveFailures']} "
            f"lastFailure={candidate['evidence']['lastFailureAt']}"
        )
    before = _registry_retirement_counts(view_before)
    print(
        f"before: authority={authority_before} active={before['activeSourceCount']} "
        f"pending={before['pendingCount']} hiddenPending={before['hiddenPendingCount']} "
        f"rejected={before['rejectedCount']}"
    )
    if not args.apply:
        print("dry run: pass --apply --expect-count <n> to write")
        return 0
    if args.expect_count is None:
        raise SystemExit("--apply requires --expect-count <n>")
    if args.expect_count != len(candidates):
        raise SystemExit(
            f"plan size {len(candidates)} does not match --expect-count {args.expect_count}"
        )
    retired_at = datetime.now(UTC).isoformat()
    retired_rows = [
        transition_fetch_failure_retire(
            candidate["row"],
            retired_by="registry_retire_stuck_failures",
            at=retired_at,
            evidence=candidate["evidence"],
        )
        for candidate in candidates
    ]
    backup_path = _backup_retire_files(
        state_path=state_path,
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        backup_dir=Path(args.backup_dir),
    )
    _next_state, result, authority = apply_registry_retirement_delta_to_authority(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        retired_rows=retired_rows,
        reason="registry_retire_stuck_failures",
        source_state_payload={"sources": rows},
        load_json_array=load_json_array,
        save_registry_state_atomic=save_registry_state_atomic,
        save_json_atomic=save_json_atomic,
    )
    readback_view, authority_after = load_registry_read_view(
        active_path=active_path,
        pending_path=pending_path,
        rejected_path=rejected_path,
        source_state_payload={"sources": rows},
        load_json_array=load_json_array,
    )
    active_ids = {
        str(row.get("id") or "")
        for row in readback_view.get("active") or []
        if isinstance(row, dict)
    }
    pending_by_id = {
        str(row.get("id") or ""): row
        for row in readback_view.get("pending") or []
        if isinstance(row, dict)
    }
    retired_ids = {candidate["sourceId"] for candidate in candidates}
    still_active = sorted(retired_ids & active_ids)
    missing_pending: list[str] = []
    bad_pending: list[str] = []
    for source_id in sorted(retired_ids):
        row = pending_by_id.get(source_id)
        if row is None:
            missing_pending.append(source_id)
            continue
        if not (
            is_hidden_from_default(row)
            and str(row.get("pendingReason") or "") == "fetch_failure_retire"
            and str(row.get("retiredReason") or "") == "fetch_failure_retire"
            and str(row.get("retiredAt") or "") == retired_at
            and isinstance(row.get("retirementEvidence"), dict)
        ):
            bad_pending.append(source_id)
    if (
        int(result.get("retired") or 0) != len(candidates)
        or still_active
        or missing_pending
        or bad_pending
    ):
        raise SystemExit(
            "read-back mismatch: "
            f"retired={result.get('retired')} still_active={still_active[:3]} "
            f"missing_pending={missing_pending[:3]} bad_pending={bad_pending[:3]}"
        )
    state_readback = read_source_state(state_path)
    if len(state_readback) != len(rows):
        raise SystemExit("state read-back mismatch: source state row count changed")
    after = _registry_retirement_counts(readback_view)
    print(
        f"applied: retired={result.get('retired')} requested={len(candidates)} "
        f"authority={authority} (read back {authority_after}) backup={backup_path}"
    )
    print(
        f"after: active={after['activeSourceCount']} pending={after['pendingCount']} "
        f"hiddenPending={after['hiddenPendingCount']} rejected={after['rejectedCount']} "
        f"stateRows={len(state_readback)} (state file unchanged)"
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state", required=True, type=Path, help="jobs-source-state.json to update"
    )
    parser.add_argument("--min-failures", type=int, default=STATIC_CIRCUIT_BREAKER_MIN_FAILURES)
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS)
    parser.add_argument("--backup-dir", type=Path, default=Path("_out"))
    parser.add_argument("--expect-count", type=int, default=None)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--schedule-no-jobs",
        action="store_true",
        help="stamp nextCheckAt on zero-kept rows instead of parking failed ones",
    )
    parser.add_argument("--recheck-days", type=int, default=DEFAULT_NO_JOBS_RECHECK_DAYS)
    parser.add_argument(
        "--list-due",
        action="store_true",
        help="print parked rows due for a recheck; never writes state",
    )
    parser.add_argument("--due-after-days", type=int, default=DEFAULT_DUE_AFTER_DAYS)
    parser.add_argument("--out", type=Path, help="write the due list here (with --list-due)")
    parser.add_argument(
        "--retire-stuck",
        action="store_true",
        help="retire active registry rows past the fetch-failure quarantine into hidden pending",
    )
    parser.add_argument("--registry-active", type=Path, default=None)
    parser.add_argument("--registry-pending", type=Path, default=None)
    parser.add_argument("--registry-rejected", type=Path, default=None)
    args = parser.parse_args(argv)

    rows = read_source_state(args.state)
    print(f"state: {args.state} ({len(rows)} rows)")

    if args.list_due:
        due = select_due_for_recheck(rows, due_after_days=args.due_after_days)
        print(f"due: {len(due)} parked row(s) older than {args.due_after_days} days")
        for row in due[:5]:
            print(f"  {row['name']}  lastFailure={row['lastFailureAt']}")
        if args.out:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(
                json.dumps({"due": due}, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            print(f"due list written to {args.out}")
        return 0

    if args.retire_stuck:
        if args.schedule_no_jobs or args.list_due:
            raise SystemExit(
                "--retire-stuck cannot be combined with --schedule-no-jobs or --list-due"
            )
        return _run_retire_stuck(args, rows)

    if args.schedule_no_jobs:
        planned_values, skipped = select_no_jobs_recheck(
            rows, days=args.recheck_days, now=datetime.now(UTC)
        )
        field = "nextCheckAt"
        print(
            f"plan: {len(planned_values)} zero-kept row(s) get a {args.recheck_days}-day "
            "no-jobs recheck"
        )
        _print_reasons(skipped)
        for name in sorted(planned_values)[:5]:
            print(f"  {name}  lastKeptCount={rows[name].get('lastKeptCount')}")
        planned = {name: {field: value} for name, value in planned_values.items()}
    else:
        planned_values, skipped = select_candidates(
            rows, min_failures=args.min_failures, days=args.days
        )
        print(
            f"plan: {len(planned_values)} static row(s) at {args.min_failures}+ failures get a "
            f"{args.days}-day park"
        )
        _print_reasons(skipped)
        for name in sorted(planned_values)[:5]:
            print(f"  {name}  failures={rows[name].get('consecutiveFailures')}")
        planned = {name: {"quarantinedUntilAt": until} for name, until in planned_values.items()}

    if not args.apply:
        print("dry run: pass --apply --expect-count <n> to write")
        return 0
    if args.expect_count is None:
        raise SystemExit("--apply requires --expect-count <n>")
    if args.expect_count != len(planned):
        raise SystemExit(
            f"plan size {len(planned)} does not match --expect-count {args.expect_count}"
        )

    backup_path = apply_state_fields(args.state, planned, backup_dir=args.backup_dir)
    print(f"applied {len(planned)} update(s); backup: {backup_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
