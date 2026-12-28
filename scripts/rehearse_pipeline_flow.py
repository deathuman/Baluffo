#!/usr/bin/env python3
"""Rehearse the real pipeline -> SQLite mirror -> availability sweep flow locally.

The script copies a read-only live data dump to a working directory under
``_out/local-rehearsal/`` (never writes inside the source dump), runs the real
pipeline finalization with a deterministic duplicate-pair loader, publishes the
feed into SQLite, and runs the real availability sweep with a deterministic
validator.  Every check prints ``PASS``/``FAIL`` with the real counts.

The working copy is removed at the end of the run, pass or fail, so a rehearsal does
not leave a multi-hundred-megabyte database copy behind. Pass ``--keep-work-dir`` to
keep it on purpose for inspection.

Exit code is 0 only when every check passes.
"""

from __future__ import annotations

import argparse
import gc
import gzip
import json
import shutil
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import src.bridge.task_launch_jobs_feed as jobs_feed_module  # noqa: E402
from src.bridge.job_availability_service import JobAvailabilityService  # noqa: E402
from src.jobs.non_game_rule import classify_non_game_rows  # noqa: E402
from src.jobs.state_lifecycle_normalization import read_job_lifecycle_state  # noqa: E402
from src.pipeline_io import write_pipeline_rows_sidecar  # noqa: E402
from src.shared.json_io import read_json  # noqa: E402
from src.storage import BaluffoStore, JobRuntimeStore  # noqa: E402
from tests.helpers.pipeline_store_shapes import (  # noqa: E402
    CHECKPOINT_NAME,
    FEED_NAME,
    HISTORY_NAME,
    LIFECYCLE_NAME,
    PLAN_NAME,
    PROGRESS_NAME,
    TOMBSTONE_NAME,
    closed_evidence,
    dedupe_pair_loader,
    fresh_check_time,
    live_evidence,
    publish_feed_to_sqlite,
    read_pipeline_report,
    run_real_pipeline,
    store_agreement,
    sweep_progress_check,
    wait_for_sweep,
)

DEFAULT_SOURCE = ROOT / "_out" / "live-dump-2026-12-23" / "data"
DEFAULT_WORK_DIR = ROOT / "_out" / "local-rehearsal" / "pipeline-flow"


class CheckLog:
    def __init__(self) -> None:
        self.rows: list[tuple[str, bool, str]] = []

    def add(self, name: str, ok: bool, detail: str) -> None:
        passed = bool(ok)
        self.rows.append((name, passed, detail))
        print(f"{'PASS' if passed else 'FAIL'}  {name} - {detail}", flush=True)

    def info(self, detail: str) -> None:
        print(f"INFO  {detail}", flush=True)

    @property
    def failed(self) -> list[tuple[str, bool, str]]:
        return [row for row in self.rows if not row[1]]


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the real pipeline + sweep rehearsal on a copy of the live dump."
    )
    parser.add_argument(
        "--source", default=str(DEFAULT_SOURCE), help="Read-only live dump data dir."
    )
    parser.add_argument(
        "--work-dir",
        default=str(DEFAULT_WORK_DIR),
        help="Working copy directory (recreated on every run, removed at the end).",
    )
    parser.add_argument(
        "--keep-work-dir",
        action="store_true",
        help="Keep the working copy after the run instead of removing it.",
    )
    parser.add_argument("--batch-size", type=int, default=4000, help="Sweep apply batch size.")
    parser.add_argument("--pairs", type=int, default=2, help="Dedupe pairs returned by the loader.")
    parser.add_argument("--solo", type=int, default=1, help="Solo rows returned by the loader.")
    parser.add_argument("--max-concurrent", type=int, default=4, help="Sweep check concurrency.")
    parser.add_argument("--timeout-s", type=float, default=900.0, help="Sweep wait timeout.")
    return parser.parse_args(argv)


def _source_index(root: Path) -> dict[str, tuple[int, int]]:
    return {
        str(path.relative_to(root)): (path.stat().st_size, path.stat().st_mtime_ns)
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _lifecycle_by_availability_id(data_dir: Path) -> dict[str, dict[str, Any]]:
    lifecycle = read_job_lifecycle_state(data_dir / LIFECYCLE_NAME)
    return {
        str(entry.get("availabilityId") or ""): entry
        for entry in lifecycle.values()
        if isinstance(entry, dict) and entry.get("availabilityId")
    }


def _tombstone_keys(data_dir: Path) -> set[str]:
    payload = read_json(data_dir / TOMBSTONE_NAME, {})
    rows = payload.get("rows") if isinstance(payload, dict) else None
    return set(rows) if isinstance(rows, dict) else set()


def _skipped_diagnostics(diagnostics: list[dict[str, Any]]) -> dict[str, str]:
    skipped: dict[str, str] = {}
    for item in diagnostics:
        if item.get("code") != "jobs_feed_availability_restore_skipped":
            continue
        details = item.get("details") if isinstance(item.get("details"), dict) else {}
        availability_id = str(details.get("availabilityId") or "")
        if availability_id:
            skipped[availability_id] = str(details.get("rule") or "")
    return skipped


def _release_work_dir_handles(work_dir: Path) -> None:
    """Let background workers finish and close cached stores before deletion."""
    try:
        from src.bridge.task_launch_jobs_feed import wait_for_jobs_feed_generation_cleanup
    except ImportError:
        pass
    else:
        wait_for_jobs_feed_generation_cleanup(work_dir, timeout_s=5.0)
    try:
        from src.bridge.storage_health import close_storage_stores
    except ImportError:
        pass
    else:
        close_storage_stores()
    gc.collect()


def _remove_work_dir(work_dir: Path) -> None:
    def _on_error(func: Any, raw_path: str, _exc_info: Any) -> None:
        try:
            Path(raw_path).chmod(0o777)
        except OSError:
            pass
        try:
            func(raw_path)
        except OSError:
            pass

    for attempt in range(20):
        if not work_dir.exists():
            return
        shutil.rmtree(work_dir, onerror=_on_error)
        if not work_dir.exists():
            return
        _release_work_dir_handles(work_dir)
        if attempt < 19:
            time.sleep(0.1)
    raise RuntimeError(f"Could not remove rehearsal work dir: {work_dir}")


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    checks = CheckLog()
    source = Path(args.source).resolve()
    work_dir = Path(args.work_dir).resolve()
    if not source.is_dir():
        print(f"FAIL  source_dump_exists - missing live dump: {source}")
        return 1
    if work_dir == source or source in work_dir.parents:
        print(f"FAIL  work_copy_isolated - work dir must not be inside the live dump: {work_dir}")
        return 1
    if work_dir.exists() and source in work_dir.resolve().parents:
        print(f"FAIL  work_copy_isolated - work dir is inside the live dump: {work_dir}")
        return 1

    started = time.time()
    source_before = _source_index(source)
    source_feed_rows = read_json(source / FEED_NAME, [])
    source_lifecycle_rows = read_job_lifecycle_state(source / LIFECYCLE_NAME)
    checks.info(
        "source dump (read-only): "
        f"files={len(source_before)} feedJsonRows={len(source_feed_rows)} "
        f"lifecycleRows={len(source_lifecycle_rows)}"
    )

    if work_dir.exists():
        shutil.rmtree(work_dir)
    work_dir.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, work_dir)
    try:
        copied_files = sum(1 for path in work_dir.rglob("*") if path.is_file())
        checks.add(
            "work_copy_isolated",
            source not in work_dir.parents and work_dir != source,
            f"workCopy={work_dir} copiedFiles={copied_files} sourceFiles={len(source_before)}",
        )
        return _run_rehearsal(
            args,
            checks=checks,
            source=source,
            work_dir=work_dir,
            started=started,
            source_before=source_before,
            source_feed_rows=source_feed_rows,
            source_lifecycle_rows=source_lifecycle_rows,
        )
    finally:
        if args.keep_work_dir:
            checks.info(f"kept work dir: {work_dir}")
        else:
            _remove_work_dir(work_dir)
            checks.info(f"removed work dir: {work_dir}")


def _run_rehearsal(
    args: argparse.Namespace,
    *,
    checks: CheckLog,
    source: Path,
    work_dir: Path,
    started: float,
    source_before: dict[str, tuple[int, int]],
    source_feed_rows: list[Any],
    source_lifecycle_rows: dict[str, Any],
) -> int:
    # From here on every read/write targets the working copy.  Opening the
    # SQLite database even read-only checkpoints WAL files, so the source dump
    # must never be opened directly.
    baseline_feed = read_json(work_dir / FEED_NAME, [])
    baseline_feed_ids = {
        str(row.get("availabilityId") or "")
        for row in baseline_feed
        if isinstance(row, dict) and row.get("availabilityId")
    }
    baseline_by_id = _lifecycle_by_availability_id(work_dir)
    baseline_status_counts = Counter(
        str(entry.get("availabilityStatus") or "available") for entry in baseline_by_id.values()
    )
    baseline_available_ids = {
        availability_id
        for availability_id, entry in baseline_by_id.items()
        if str(entry.get("availabilityStatus") or "available") == "available"
    }
    baseline_orphan_ids = baseline_available_ids - baseline_feed_ids
    baseline_plan = read_json(work_dir / PLAN_NAME, {})
    baseline_plan_rows = baseline_plan.get("rows") if isinstance(baseline_plan, dict) else []
    baseline_progress = read_json(work_dir / PROGRESS_NAME, {})
    baseline_progress = baseline_progress if isinstance(baseline_progress, dict) else {}
    baseline_tombstone_payload = read_json(work_dir / TOMBSTONE_NAME, {})
    baseline_tombstones = (
        baseline_tombstone_payload.get("rows")
        if isinstance(baseline_tombstone_payload, dict)
        else {}
    )
    if not isinstance(baseline_tombstones, dict):
        baseline_tombstones = {}
    with BaluffoStore(work_dir) as storage:
        baseline_authority = dict(storage.get_authority_modes())
        baseline_sqlite_rows = JobRuntimeStore(storage).current_rows()

    # The rows sidecar is a derived cache of jobs-unified.json; this live dump
    # has a stale sidecar (SQLite-era rows) that no longer matches the cleaned
    # JSON feed.  Seeding reads the sidecar first, so align it on the copy to
    # avoid reintroducing rows the published feed already dropped.
    sidecar_rows = 0
    try:
        with gzip.open(
            work_dir / f"{FEED_NAME}.rows.jsonl.gz", mode="rt", encoding="utf-8"
        ) as handle:
            sidecar_ids: set[str] = set()
            for line in handle:
                if not line.strip():
                    continue
                row = json.loads(line)
                if isinstance(row, dict):
                    sidecar_rows += 1
                    sidecar_ids.add(str(row.get("availabilityId") or ""))
    except (OSError, EOFError, ValueError):
        sidecar_ids = set()
    sidecar_rows_before = sidecar_rows
    sidecar_rebuilt = False
    sidecar_aligned = sidecar_ids == baseline_feed_ids and sidecar_rows == len(baseline_feed)
    if not sidecar_aligned and baseline_feed:
        write_pipeline_rows_sidecar(work_dir / FEED_NAME, baseline_feed)
        sidecar_rows = len(baseline_feed)
        sidecar_rebuilt = True
        sidecar_aligned = True
    checks.add(
        "work_copy_sidecar_ready",
        sidecar_aligned
        and len(baseline_feed) == len(source_feed_rows)
        and len(baseline_by_id) == len(source_lifecycle_rows),
        f"copiedFeedRows={len(baseline_feed)} sourceFeedRows={len(source_feed_rows)} "
        f"copiedLifecycleRows={len(baseline_by_id)} sourceLifecycleRows={len(source_lifecycle_rows)} "
        f"sidecarRowsBefore={sidecar_rows_before} sidecarRowsAfter={sidecar_rows} "
        f"sidecarRebuilt={sidecar_rebuilt}",
    )
    checks.info(
        "baseline copy: "
        f"feedJson={len(baseline_feed)} sqlite={len(baseline_sqlite_rows)} "
        f"authority.jobsFeed={baseline_authority.get('jobsFeed', '')} "
        f"lifecycle={len(baseline_by_id)} statuses={dict(baseline_status_counts)} "
        f"availableOutsideFeed={len(baseline_orphan_ids)} "
        f"tombstones={len(baseline_tombstones)} "
        f"planRows={len(baseline_plan_rows) if isinstance(baseline_plan_rows, list) else 0} "
        f"progress.state={baseline_progress.get('state', '')} "
        f"progress.leftReason={baseline_progress.get('leftReason', '')} "
        f"progress.plannedCount={baseline_progress.get('plannedCount', 0)} "
        f"progress.planCreatedAt={baseline_progress.get('planCreatedAt', '')}"
    )

    # ── Stage 1: real pipeline with a dedupe-pair loader ─────────────────
    pipeline_started = time.perf_counter()
    loader = dedupe_pair_loader(args.pairs, solo_count=args.solo, prefix="rehearsal")
    run_real_pipeline(
        work_dir,
        loaders=[("rehearsal_source", loader)],
        seed_from_existing_output=True,
        run_id="rehearsal_pipeline",
    )
    report = read_pipeline_report(work_dir)
    feed_after_pipeline_rows = read_json(work_dir / FEED_NAME, [])
    feed_after_pipeline_ids = {
        str(row.get("availabilityId") or "")
        for row in feed_after_pipeline_rows
        if isinstance(row, dict) and row.get("availabilityId")
    }
    after_by_id = _lifecycle_by_availability_id(work_dir)
    pipeline_output_count = int((report.get("summary") or {}).get("outputCount") or 0)
    checks.add(
        "pipeline_terminal_clean",
        bool(report.get("finishedAt"))
        and bool(report.get("runId"))
        and pipeline_output_count == len(feed_after_pipeline_rows),
        f"runId={report.get('runId', '')} finishedAt={report.get('finishedAt', '')} "
        f"outputCount={pipeline_output_count} feedRows={len(feed_after_pipeline_rows)} "
        f"elapsedMs={int((time.perf_counter() - pipeline_started) * 1000)}",
    )

    lifecycle_before_keys = set(baseline_by_id)
    new_ids = {
        availability_id
        for availability_id in after_by_id
        if availability_id not in lifecycle_before_keys
    }
    new_closed = {
        availability_id
        for availability_id in new_ids
        if str(after_by_id[availability_id].get("availabilityStatus") or "") == "unavailable"
    }
    new_available = {
        availability_id
        for availability_id in new_ids
        if str(after_by_id[availability_id].get("availabilityStatus") or "") == "available"
    }
    new_feed_ids = feed_after_pipeline_ids - baseline_feed_ids
    expected_new_rows = 2 * args.pairs + args.solo
    dedupe_ok = (
        len(new_ids) == expected_new_rows
        and len(new_closed) == args.pairs
        and not (new_closed & feed_after_pipeline_ids)
        and len(new_available) == args.pairs + args.solo
        and new_available <= feed_after_pipeline_ids
        and new_feed_ids == new_available
    )
    checks.add(
        "pipeline_fetch_dedupe_closed_merged_rows",
        dedupe_ok,
        f"pairs={args.pairs} solo={args.solo} newLifecycleRows={len(new_ids)} "
        f"expectedNewRows={expected_new_rows} newMergedAwayClosed={len(new_closed)} "
        f"expectedClosed={args.pairs} newFeedRows={len(new_feed_ids)} "
        f"expectedFeedRows={args.pairs + args.solo}",
    )

    plan_after_pipeline = read_json(work_dir / PLAN_NAME, {})
    plan_rows_raw = plan_after_pipeline.get("rows") if isinstance(plan_after_pipeline, dict) else []
    plan_rows = [row for row in plan_rows_raw or [] if isinstance(row, dict)]
    plan_ids_list = [str(row.get("availabilityId") or "") for row in plan_rows]
    plan_ids = set(plan_ids_list)
    link_by_plan_id = {
        str(row.get("availabilityId") or ""): str(row.get("jobLink") or "") for row in plan_rows
    }
    merged_away_in_plan = sorted(new_closed & plan_ids)
    pipeline_agreement = store_agreement(
        work_dir,
        allow_orphan_ids=baseline_orphan_ids,
        expected_sqlite=False,
        check_plan=True,
    )
    checks.add(
        "pipeline_store_agreement",
        pipeline_agreement["ok"] and not merged_away_in_plan,
        f"feed={pipeline_agreement['counts']['feed']} "
        f"lifecycle={pipeline_agreement['counts']['lifecycle']} "
        f"available={pipeline_agreement['counts']['availableLifecycle']} "
        f"availableOutsideFeed={pipeline_agreement['counts']['availableOutsideFeed']} "
        f"baselineOrphans={len(baseline_orphan_ids)} "
        f"tombstones={pipeline_agreement['counts']['tombstones']} planRows={len(plan_ids)} "
        f"mergedAwayInPlan={len(merged_away_in_plan)} "
        f"problems={pipeline_agreement['problems']}",
    )

    # ── Stage 2: real SQLite mirror ──────────────────────────────────────
    mirror_started = time.perf_counter()
    mirror = publish_feed_to_sqlite(work_dir, report)
    mirror_ok = (
        mirror.get("ok") is True
        and mirror.get("status") == "published"
        and mirror.get("mode") == "sqlite"
        and int(mirror.get("rowCount") or 0) == len(feed_after_pipeline_rows)
        and bool(str(mirror.get("generation") or "").strip())
    )
    checks.add(
        "mirror_published",
        mirror_ok,
        f"ok={mirror.get('ok')} status={mirror.get('status')} mode={mirror.get('mode')} "
        f"rowCount={mirror.get('rowCount')} feedRows={len(feed_after_pipeline_rows)} "
        f"generation={mirror.get('generation', '')} error={mirror.get('error', '')} "
        f"elapsedMs={int((time.perf_counter() - mirror_started) * 1000)}",
    )
    mirror_agreement = store_agreement(
        work_dir,
        allow_orphan_ids=baseline_orphan_ids,
        expected_sqlite=True,
        check_plan=True,
    )
    checks.add(
        "mirror_store_agreement",
        mirror_agreement["ok"],
        f"feed={mirror_agreement['counts']['feed']} "
        f"sqlite={mirror_agreement['counts']['sqlite']} "
        f"lifecycle={mirror_agreement['counts']['lifecycle']} "
        f"availableOutsideFeed={mirror_agreement['counts']['availableOutsideFeed']} "
        f"baselineOrphans={len(baseline_orphan_ids)} "
        f"tombstones={mirror_agreement['counts']['tombstones']} "
        f"authority.jobsFeed={mirror_agreement['authorityModes'].get('jobsFeed', '')} "
        f"problems={mirror_agreement['problems']}",
    )

    # Stale sweep progress from an earlier plan is a live-dump state-file
    # hazard. Detect it and leave it in place: the sweep must ignore saved
    # progress whose planCreatedAt or ID set does not match the new plan.
    plan_created_at = str(plan_after_pipeline.get("createdAt") or "")
    prior_progress = read_json(work_dir / PROGRESS_NAME, {})
    prior_progress = prior_progress if isinstance(prior_progress, dict) else {}
    prior_state = str(prior_progress.get("state") or "")
    prior_left_reason = str(prior_progress.get("leftReason") or "")
    prior_planned_count = int(prior_progress.get("plannedCount") or 0)
    prior_plan_created_at = str(prior_progress.get("planCreatedAt") or "")
    prior_completed = {str(item) for item in prior_progress.get("completedIds") or []}
    prior_pending = {str(item) for item in prior_progress.get("pendingIds") or []}
    prior_ids = prior_completed | prior_pending
    prior_ids_match = (
        prior_ids == plan_ids
        if prior_state != "completed"
        else (not prior_ids and prior_planned_count == len(plan_ids))
    )
    prior_matches_plan = prior_plan_created_at == plan_created_at and prior_ids_match
    if prior_progress and not prior_matches_plan:
        overlap_completed = len(prior_completed & plan_ids)
        overlap_pending = len(prior_pending & plan_ids)
        resumable = prior_state in {"in_progress", "stopped"}
        checks.add(
            "sweep_progress_precondition",
            True,
            "stale progress from an earlier plan left in place for the sweep to ignore: "
            f"state={prior_state} leftReason={prior_left_reason} "
            f"resumable={resumable} priorPlannedCount={prior_planned_count} "
            f"priorPlanCreatedAt={prior_plan_created_at} "
            f"planCreatedAt={plan_created_at} planRows={len(plan_ids)} "
            f"completedOverlap={overlap_completed} pendingOverlap={overlap_pending}",
        )
    elif prior_state in {"in_progress", "stopped"}:
        checks.add(
            "sweep_progress_precondition",
            True,
            f"saved progress matches plan: state={prior_state} "
            f"completed={len(prior_completed)} pending={len(prior_pending)} planRows={len(plan_ids)}",
        )
    else:
        checks.add(
            "sweep_progress_precondition",
            True,
            f"no stale resumable progress on the copy: state={prior_state or '<none>'} planRows={len(plan_ids)}",
        )

    # ── Stage 3: deterministic real sweep ────────────────────────────────
    feed_ids = set(feed_after_pipeline_ids)
    lifecycle_by_id = after_by_id
    available_ids = {
        availability_id
        for availability_id, entry in lifecycle_by_id.items()
        if str(entry.get("availabilityStatus") or "available").lower() == "available"
    }
    overdue_ids = {
        availability_id
        for availability_id, entry in lifecycle_by_id.items()
        if str(entry.get("availabilityStatus") or "").lower() == "verification_overdue"
    }
    orphan_ids = available_ids - feed_ids
    raw_tombstone_keys = _tombstone_keys(work_dir)
    bad_restore_candidates = sorted(
        availability_id
        for availability_id in orphan_ids
        if availability_id not in raw_tombstone_keys
    )
    skipped_candidates = set(bad_restore_candidates[::50])
    sorted_feed_ids = sorted(feed_ids)
    closed_feed_candidates = set(sorted_feed_ids[::10])

    # Decide the validator policy per plan row first, then key it by URL so
    # duplicate URLs get one consistent answer.
    url_kind: dict[str, str] = {}
    url_conflicts: set[str] = set()
    for availability_id in plan_ids_list:
        link = link_by_plan_id.get(availability_id, "")
        if availability_id in closed_feed_candidates:
            kind = "closed"
        elif availability_id in orphan_ids and availability_id not in skipped_candidates:
            kind = "closed"
        else:
            kind = "live"
        if not link:
            continue
        if link in url_kind and url_kind[link] != kind:
            url_conflicts.add(link)
        url_kind[link] = kind
    for link in url_conflicts:
        url_kind[link] = "closed"

    effective_live_plan_ids = {
        availability_id
        for availability_id in plan_ids_list
        if url_kind.get(link_by_plan_id.get(availability_id, ""), "closed") == "live"
    }
    effective_closed_plan_ids = plan_ids - effective_live_plan_ids
    raw_tombstones_payload = read_json(work_dir / TOMBSTONE_NAME, {})
    raw_tombstone_rows = (
        raw_tombstones_payload.get("rows") if isinstance(raw_tombstones_payload, dict) else {}
    )
    if not isinstance(raw_tombstone_rows, dict):
        raw_tombstone_rows = {}

    def _restorable(availability_id: str) -> bool:
        entry = raw_tombstone_rows.get(availability_id)
        if not isinstance(entry, dict):
            return False
        canonical = entry.get("canonicalRow")
        return (
            isinstance(canonical, dict)
            and bool(canonical)
            and str(canonical.get("availabilityId") or "") == availability_id
        )

    skipped_expected = {
        availability_id
        for availability_id in effective_live_plan_ids
        if availability_id not in feed_ids and not _restorable(availability_id)
    }
    restored_expected = {
        availability_id
        for availability_id in effective_live_plan_ids
        if availability_id not in feed_ids and availability_id not in skipped_expected
    }
    expected_closed_count = sum(
        1
        for availability_id in effective_closed_plan_ids
        if str(lifecycle_by_id[availability_id].get("availabilityStatus") or "available").lower()
        != "unavailable"
    )
    expected_final_feed_ids = {
        availability_id
        for availability_id in feed_ids
        if availability_id not in effective_closed_plan_ids
    } | restored_expected
    cleanup_source_rows: list[dict[str, Any]] = []
    for row in feed_after_pipeline_rows:
        availability_id = str(row.get("availabilityId") or "")
        if availability_id not in expected_final_feed_ids:
            continue
        merged_row = dict(row)
        lifecycle_entry = after_by_id.get(availability_id)
        if isinstance(lifecycle_entry, dict):
            # The sweep merges the lifecycle entry into each live feed row.
            merged_row.update(lifecycle_entry)
        cleanup_source_rows.append(merged_row)
    cleanup_safe_ids = {
        str(row.get("availabilityId") or "")
        for row, verdict in zip(
            cleanup_source_rows,
            classify_non_game_rows(cleanup_source_rows),
            strict=False,
        )
        if verdict["bucket"] == "safe"
    }
    expected_final_feed_ids -= cleanup_safe_ids
    checks.info(
        "sweep policy: "
        f"planRows={len(plan_ids)} closedFeed={len(closed_feed_candidates)} "
        f"liveFeed={len(feed_ids - closed_feed_candidates)} "
        f"orphansOutsideFeed={len(orphan_ids)} liveSkipOrphans={len(skipped_expected)} "
        f"overdueRows={len(overdue_ids)} restoredOutsideFeed={len(restored_expected)} "
        f"expectedClosed={expected_closed_count} expectedFinalFeed={len(expected_final_feed_ids)} "
        f"expectedCleanupSafe={len(cleanup_safe_ids)} urlConflicts={len(url_conflicts)}"
    )

    baseline_history_payload = read_json(work_dir / HISTORY_NAME, {})
    baseline_history_rows = (
        baseline_history_payload.get("rows") if isinstance(baseline_history_payload, dict) else []
    )
    baseline_history_ids = {
        str(row.get("availabilityId") or "")
        for row in baseline_history_rows or []
        if isinstance(row, dict) and row.get("availabilityId")
    }

    checked_at = fresh_check_time(minutes=120)

    class Validator:
        def check(self, url: str) -> dict[str, Any]:
            if url_kind.get(url, "closed") == "live":
                return live_evidence(url, checked_at=checked_at)
            return closed_evidence(url, checked_at=checked_at)

    diagnostics: list[dict[str, Any]] = []
    original_record = jobs_feed_module.storage_health_mod.record_storage_diagnostic

    def capture_diagnostic(data_dir_arg: Any, **fields: Any) -> Any:
        diagnostics.append(dict(fields))
        try:
            return original_record(data_dir_arg, **fields)
        except Exception:
            return None

    jobs_feed_module.storage_health_mod.record_storage_diagnostic = capture_diagnostic
    logs: list[tuple[str, str, dict[str, Any]]] = []
    service = JobAvailabilityService(
        data_dir=work_dir,
        local_store_factory=lambda: None,
        validator=Validator(),
        enforce_direct=True,
        apply_batch_size=args.batch_size,
        bridge_log=lambda level, event, **fields: logs.append((level, event, dict(fields))),
    )
    sweep_started = time.perf_counter()
    start_result = service.start_sweep_from_plan(max_concurrent=args.max_concurrent)
    checks.info(
        "sweep started: "
        f"planned={start_result.get('planned')} started={start_result.get('started')} "
        f"queued={start_result.get('queued')} checked={start_result.get('checked')} "
        f"left={start_result.get('left')} resumed={start_result.get('resumed', False)}"
    )
    waited = wait_for_sweep(service, timeout_s=args.timeout_s)
    if not waited:
        checks.add(
            "sweep_finished",
            False,
            f"sweep did not finish within {args.timeout_s}s",
        )
        try:
            service.shutdown_sweep(reason="rehearsal_timeout")
        except Exception:
            pass
        print("REHEARSAL FAILED: sweep timeout", flush=True)
        return 1

    # The sweep thread clears just before the post-sweep non-game cleanup log.
    cleanup_deadline = time.monotonic() + 120.0
    while time.monotonic() < cleanup_deadline:
        if any(event == "availability_sweep_non_game_cleanup" for _level, event, _ in logs):
            break
        time.sleep(0.05)
    sweep_elapsed_ms = int((time.perf_counter() - sweep_started) * 1000)

    progress_check = sweep_progress_check(work_dir)
    progress = progress_check["progress"]
    progress_ok = (
        progress_check["ok"] and int(progress.get("closedCount") or 0) == expected_closed_count
    )
    checks.add(
        "sweep_progress_completed",
        progress_ok,
        f"state={progress.get('state')} leftReason={progress.get('leftReason')} "
        f"planned={progress.get('plannedCount')} checked={progress.get('checkedCount')} "
        f"closed={progress.get('closedCount')} expectedClosed={expected_closed_count} "
        f"left={progress.get('leftCount')} planRows={len(plan_ids)} "
        f"elapsedMs={sweep_elapsed_ms} problems={progress_check['problems']}",
    )

    failed_diagnostics = [
        item
        for item in diagnostics
        if item.get("code")
        in {"jobs_feed_availability_reconcile_failed", "jobs_feed_sqlite_export_failed"}
    ]
    stopped_events = [
        fields
        for _level, event, fields in logs
        if event in {"availability_sweep_stopped", "availability_sweep_failed"}
    ]
    bad_stops = [
        fields
        for fields in stopped_events
        if str(fields.get("leftReason") or "") in {"apply_failed", "sweep_failed"}
    ]
    checks.add(
        "sweep_no_apply_failed",
        not failed_diagnostics
        and not bad_stops
        and str(progress.get("leftReason") or "") not in {"apply_failed", "sweep_failed"},
        f"failedDiagnostics={len(failed_diagnostics)} badStopEvents={len(bad_stops)} "
        f"stoppedEvents={len(stopped_events)} progress.leftReason={progress.get('leftReason', '')}",
    )

    skipped_actual = _skipped_diagnostics(diagnostics)
    rule_counts = Counter(rule or "<empty>" for rule in skipped_actual.values())
    checks.add(
        "sweep_skipped_restore_rows",
        set(skipped_actual) == skipped_expected
        and len(skipped_actual) == len(skipped_expected)
        and all(rule for rule in skipped_actual.values()),
        f"skippedActual={len(skipped_actual)} skippedExpected={len(skipped_expected)} "
        f"rules={dict(rule_counts)}",
    )

    cleanup_events = [
        fields for _level, event, fields in logs if event == "availability_sweep_non_game_cleanup"
    ]
    cleanup = cleanup_events[-1] if cleanup_events else {}
    final_lifecycle = _lifecycle_by_availability_id(work_dir)
    final_tombstone_keys = _tombstone_keys(work_dir)
    cleanup_removed_closed = all(
        str((final_lifecycle.get(availability_id) or {}).get("availabilityStatus") or "").lower()
        == "unavailable"
        and availability_id in final_tombstone_keys
        for availability_id in cleanup_safe_ids
    )
    checks.add(
        "sweep_non_game_cleanup",
        bool(cleanup_events)
        and int(cleanup.get("removed") or 0) == len(cleanup_safe_ids)
        and int(cleanup.get("leftovers") or 0) == 0
        and cleanup_removed_closed,
        f"rowCount={cleanup.get('rowCount')} safe={cleanup.get('safe')} "
        f"doubtful={cleanup.get('doubtful')} removed={cleanup.get('removed')} "
        f"expectedRemoved={len(cleanup_safe_ids)} leftovers={cleanup.get('leftovers')} "
        f"removedClosedWithTombstone={cleanup_removed_closed} error={cleanup.get('error', '')}",
    )

    final_agreement = store_agreement(
        work_dir,
        allow_orphan_ids=skipped_expected,
        allow_bad_tombstone_ids=(),
        expected_sqlite=True,
    )
    final_feed_rows = read_json(work_dir / FEED_NAME, [])
    final_feed_ids = {
        str(row.get("availabilityId") or "")
        for row in final_feed_rows
        if isinstance(row, dict) and row.get("availabilityId")
    }
    final_ok = (
        final_agreement["ok"]
        and final_feed_ids == expected_final_feed_ids
        and set(final_agreement["availableOutsideFeed"]) == skipped_expected
    )
    checks.add(
        "final_store_agreement",
        final_ok,
        f"feed={final_agreement['counts']['feed']} "
        f"expectedFinalFeed={len(expected_final_feed_ids)} "
        f"sqlite={final_agreement['counts']['sqlite']} "
        f"lifecycle={final_agreement['counts']['lifecycle']} "
        f"availableLifecycle={final_agreement['counts']['availableLifecycle']} "
        f"availableOutsideFeed={final_agreement['counts']['availableOutsideFeed']} "
        f"expectedSkipped={len(skipped_expected)} "
        f"unexpectedOutsideFeed={len(final_agreement['checks']['available_lifecycle_backed_by_feed']['unexpected'])} "
        f"tombstones={final_agreement['counts']['tombstones']} "
        f"problems={final_agreement['problems']}",
    )

    checkpoints = read_json(work_dir / CHECKPOINT_NAME, {})
    checkpoint_ids = {
        str(row.get("availabilityId") or "")
        for row in checkpoints.get("rows") or []
        if isinstance(row, dict) and row.get("availabilityId")
    }
    missing_checkpoints = plan_ids - checkpoint_ids
    history = read_json(work_dir / HISTORY_NAME, {})
    history_rows = history.get("rows") if isinstance(history, dict) else []
    history_ids = {
        str(row.get("availabilityId") or "")
        for row in history_rows or []
        if isinstance(row, dict) and row.get("availabilityId")
    }
    closed_feed_ids = effective_closed_plan_ids & feed_ids
    new_history_ids = history_ids - baseline_history_ids
    missing_history = closed_feed_ids - history_ids
    missing_new_history = closed_feed_ids - new_history_ids
    checks.add(
        "final_state_files",
        not missing_checkpoints
        and not missing_history
        and not missing_new_history
        and len(new_history_ids) > 0,
        f"checkpoints={len(checkpoint_ids)} missingCheckpoints={len(missing_checkpoints)} "
        f"historyRows={len(history_ids)} newHistoryRows={len(new_history_ids)} "
        f"closedFeedRows={len(closed_feed_ids)} missingHistory={len(missing_history)} "
        f"missingNewHistory={len(missing_new_history)}",
    )

    source_after = _source_index(source)
    checks.add(
        "source_dump_untouched",
        source_before == source_after,
        f"sourceFilesBefore={len(source_before)} sourceFilesAfter={len(source_after)}",
    )

    failed = checks.failed
    elapsed = round(time.time() - started, 1)
    if failed:
        print(
            f"REHEARSAL FAILED: {len(failed)} of {len(checks.rows)} checks failed in {elapsed}s",
            flush=True,
        )
        return 1
    print(f"REHEARSAL PASSED: {len(checks.rows)} checks in {elapsed}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
