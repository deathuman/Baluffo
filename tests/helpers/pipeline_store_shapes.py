"""Reusable live-shape stores for pipeline and availability-sweep flow tests.

The real pipeline regularly produces stores that hand-built one-to-one fixtures
never model: lifecycle rows that are not in the feed (dedupe merges, feed
cleanup drops), tombstones with missing or malformed ``canonicalRow`` payloads,
stale/overdue lifecycle rows, closure-heavy batches, failed and resumed sweep
progress, and a SQLite jobs-feed authority that must agree with the JSON feed
after every stage.

This module builds those shapes once so new flow tests (and the local rehearsal
script) share one builder and one agreement checker.  It is fixture code only:
no production module imports it.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import zlib
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from src import jobs_fetcher as jobs_fetcher_module
from src.bridge.task_launch_jobs_feed import JobsFeedContext, project_jobs_feed_for_pipeline
from src.jobs.availability_schedule import build_availability_sweep_plan
from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.common.config import LIGHTWEIGHT_OUTPUT_FIELDS, OUTPUT_FIELDS, REQUIRED_FIELDS
from src.jobs.models import CanonicalJob
from src.jobs.state_lifecycle import read_job_lifecycle_state, write_job_lifecycle_state
from src.pipeline_io import write_atomic_if_changed, write_pipeline_rows_sidecar
from src.shared.json_io import read_json
from src.storage import BaluffoStore, JobRuntimeStore
from src.storage.job_runtime import jobs_feed_rows_hash

STORE_TIME = "2026-12-20T09:00:00+00:00"
PLAN_TIME = "2026-12-23T09:00:00+00:00"
CHECK_TIME = "2026-12-23T10:00:00+00:00"

FEED_NAME = "jobs-unified.json"
LIGHT_FEED_NAME = "jobs-unified-light.json"
STARTUP_FEED_NAME = "jobs-unified-startup.json"
LIFECYCLE_NAME = "jobs-lifecycle-state.json"
TOMBSTONE_NAME = "jobs-availability-tombstones.json"
PLAN_NAME = "jobs-availability-sweep-plan.json"
PROGRESS_NAME = "jobs-availability-sweep-progress.json"
HISTORY_NAME = "jobs-availability-history.json"
REPORT_NAME = "jobs-fetch-report.json"
CHECKPOINT_NAME = "jobs-availability-direct-checkpoints.json"
SQLITE_NAME = "baluffo-runtime.db"

# Tombstone shapes that make a live-evidence restore unrecoverable.
BAD_TOMBSTONE_KINDS = ("missing", "empty", "mismatch")


def make_store_row(
    availability_id: str,
    *,
    index: int,
    title: str = "",
    company: str = "Shape Studio",
    job_link: str = "",
    source: str = "shape_source",
    dedup_key: str = "",
    user_state: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return one dense, canonical-output-shaped feed row."""
    link = job_link or f"https://boards.example.test/jobs/{availability_id}"
    row = CanonicalJob.from_mapping(
        {
            "id": f"job-{availability_id}",
            "dedupKey": dedup_key or f"shape-key-{index}",
            "title": title or f"Gameplay Programmer {index}",
            "company": company,
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": link,
            "sector": "Games",
            "profession": "gameplay-programmer",
            "description": "Build gameplay systems for a game studio.",
            "source": source,
            "sourceJobId": f"src-{index}",
            "fetchedAt": STORE_TIME,
            "postedAt": "2026-12-01T08:00:00+00:00",
            "status": "active",
            "firstSeenAt": STORE_TIME,
            "lastSeenAt": STORE_TIME,
            "availabilityId": availability_id,
            "availabilityStatus": "available",
            "availabilityCheckedAt": STORE_TIME,
            "availabilityVerifiedAt": STORE_TIME,
            "availabilityEvidence": {
                "kind": "source_present",
                "confidence": "definitive",
                "checkedAt": STORE_TIME,
                "source": "shape.fixture",
            },
        }
    ).to_dict()
    if user_state:
        row.update(dict(user_state))
    # Published feed rows contain exactly OUTPUT_FIELDS; dropping the extra
    # CanonicalJob helpers keeps the fixture byte-shape compatible with the
    # pipeline writer and the SQLite export projection.
    return {field_name: row.get(field_name, "") for field_name in OUTPUT_FIELDS}


def lifecycle_entry_for_row(
    row: Mapping[str, Any],
    *,
    status: str = "active",
    availability_status: str = "available",
    verified_at: str = STORE_TIME,
    unavailable_at: str = "",
    closure_origin: str = "",
    evidence_kind: str = "source_present",
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return the lifecycle entry paired with a feed row (or orphan row)."""
    entry: dict[str, Any] = {
        "status": status,
        "availabilityId": str(row.get("availabilityId") or ""),
        "availabilityStatus": availability_status,
        "availabilityCheckedAt": verified_at,
        "availabilityVerifiedAt": verified_at,
        "availabilityEvidence": {
            "kind": evidence_kind,
            "confidence": "definitive",
            "checkedAt": verified_at,
            "source": "shape.fixture",
        },
        "title": str(row.get("title") or ""),
        "company": str(row.get("company") or ""),
        "jobLink": str(row.get("jobLink") or ""),
        "source": str(row.get("source") or ""),
        "sourceJobId": str(row.get("sourceJobId") or ""),
        "firstSeenAt": str(row.get("firstSeenAt") or STORE_TIME),
        "lastSeenAt": str(row.get("lastSeenAt") or STORE_TIME),
        "dedupKey": str(row.get("dedupKey") or ""),
    }
    if unavailable_at:
        entry["availabilityUnavailableAt"] = unavailable_at
    if closure_origin:
        entry["availabilityClosureOrigin"] = closure_origin
    if extra:
        entry.update(dict(extra))
    return entry


def fresh_check_time(*, minutes: int = 60) -> str:
    """Return a check timestamp later than any lifecycle write made just before it.

    Pipeline runs stamp fresh rows with the real wall clock, so fixed fixture
    timestamps would look stale to the sweep's evidence-staleness guard.
    """
    from datetime import UTC, datetime, timedelta

    return (datetime.now(UTC) + timedelta(minutes=minutes)).replace(microsecond=0).isoformat()


def closed_evidence(
    url: str,
    *,
    checked_at: str | None = None,
    http_status: int = 404,
) -> dict[str, Any]:
    timestamp = checked_at or fresh_check_time()
    return classify_direct_response(
        DirectResponse(http_status, url),
        original_url=url,
        checked_at=timestamp,
    )


def live_evidence(url: str, *, checked_at: str | None = None) -> dict[str, Any]:
    """Return definitive direct-live evidence (the sweep reopen trigger)."""
    timestamp = checked_at or fresh_check_time()
    return {
        "kind": "direct_live",
        "confidence": "definitive",
        "checkedAt": timestamp,
        "source": urlparse(url).hostname or "direct_link",
        "httpStatus": 200,
    }


def tombstone_entry(row: Mapping[str, Any], *, reason: str = "source_absent") -> dict[str, Any]:
    return {
        "canonicalRow": dict(row),
        "retiredAt": STORE_TIME,
        "reason": reason,
    }


@dataclass
class StoreShape:
    """Handle on a written store and the ID groups that shaped it."""

    data_dir: Path
    sqlite: bool
    feed_ids: list[str] = field(default_factory=list)
    merged_away_ids: list[str] = field(default_factory=list)
    orphan_ids: list[str] = field(default_factory=list)
    bad_tombstone_ids: dict[str, str] = field(default_factory=dict)
    overdue_ids: list[str] = field(default_factory=list)
    closed_ids: list[str] = field(default_factory=list)
    archived_ids: list[str] = field(default_factory=list)
    plan: dict[str, Any] = field(default_factory=dict)
    plan_ids: list[str] = field(default_factory=list)

    @property
    def plan_path(self) -> Path:
        return self.data_dir / PLAN_NAME

    @property
    def progress_path(self) -> Path:
        return self.data_dir / PROGRESS_NAME

    @property
    def tombstone_path(self) -> Path:
        return self.data_dir / TOMBSTONE_NAME


class StoreShapeBuilder:
    """Build a store with mixed feed/lifecycle/tombstone/SQLite shapes."""

    def __init__(
        self,
        data_dir: Path,
        *,
        sqlite: bool = False,
        now: str = STORE_TIME,
        source: str = "shape_source",
    ) -> None:
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.sqlite = bool(sqlite)
        self.now = now
        self.source = source
        self.feed_rows: list[dict[str, Any]] = []
        self.lifecycle: dict[str, dict[str, Any]] = {}
        self.raw_tombstones: dict[str, dict[str, Any]] = {}
        self._counter = 0
        self._feed_ids: list[str] = []
        self._merged_away_ids: list[str] = []
        self._orphan_ids: list[str] = []
        self._bad_tombstone_ids: dict[str, str] = {}
        self._overdue_ids: list[str] = []
        self._closed_ids: list[str] = []
        self._archived_ids: list[str] = []
        self._checkpoints: dict[str, dict[str, Any]] = {}

    def _next_index(self) -> int:
        self._counter += 1
        return self._counter

    def add_feed_jobs(
        self, count: int = 1, *, title_prefix: str = "Gameplay Programmer"
    ) -> list[str]:
        """Add available rows present in both the feed and lifecycle."""
        added: list[str] = []
        for _ in range(count):
            index = self._next_index()
            availability_id = f"availability_feed_{index:04d}"
            row = make_store_row(
                availability_id,
                index=index,
                title=f"{title_prefix} {index}",
                source=self.source,
            )
            if availability_id in self.lifecycle:
                raise ValueError(f"duplicate availability id {availability_id}")
            self.feed_rows.append(row)
            self.lifecycle[f"job-{availability_id}"] = lifecycle_entry_for_row(row)
            self._feed_ids.append(availability_id)
            added.append(availability_id)
        return added

    def add_merged_away(self, count: int = 1) -> list[str]:
        """Add available lifecycle rows that have no feed row and no tombstone.

        This is the shape a fetch leaves behind when dedupe merges observed rows
        before the feed is published.
        """
        ids = self.add_orphan_available(count, tombstone="none")
        self._merged_away_ids.extend(ids)
        return ids

    def add_orphan_available(
        self,
        count: int = 1,
        *,
        tombstone: str = "none",
        closure_origin: str = "",
    ) -> list[str]:
        """Add available lifecycle rows absent from the feed.

        ``tombstone`` accepts ``none``, ``valid``, or one of
        :data:`BAD_TOMBSTONE_KINDS`.  Valid tombstones allow a later live
        restore; bad tombstones make the restore unrecoverable.
        """
        if tombstone not in {"none", "valid", *BAD_TOMBSTONE_KINDS}:
            raise ValueError(f"unknown tombstone shape: {tombstone}")
        added: list[str] = []
        for _ in range(count):
            index = self._next_index()
            availability_id = f"availability_orphan_{index:04d}"
            row = make_store_row(availability_id, index=index, source=self.source)
            entry = lifecycle_entry_for_row(row, closure_origin=closure_origin)
            self.lifecycle[f"job-{availability_id}"] = entry
            self._orphan_ids.append(availability_id)
            if tombstone != "none":
                self._write_raw_tombstone(availability_id, row, tombstone)
            added.append(availability_id)
        return added

    def add_bad_tombstone_orphans(self, count: int = 2) -> list[str]:
        """Add available orphans with missing/empty/mismatched tombstones."""
        added: list[str] = []
        for position in range(count):
            kind = BAD_TOMBSTONE_KINDS[position % len(BAD_TOMBSTONE_KINDS)]
            ids = self.add_orphan_available(1, tombstone=kind)
            self._bad_tombstone_ids[ids[0]] = kind
            added.extend(ids)
        return added

    def add_overdue_restorable(self, count: int = 1) -> list[str]:
        """Add stale ``verification_overdue`` lifecycle rows with valid tombstones."""
        added: list[str] = []
        for _ in range(count):
            index = self._next_index()
            availability_id = f"availability_overdue_{index:04d}"
            row = make_store_row(availability_id, index=index, source=self.source)
            entry = lifecycle_entry_for_row(
                row,
                status="active",
                availability_status="verification_overdue",
                verified_at=self.now,
            )
            self.lifecycle[f"job-{availability_id}"] = entry
            self.raw_tombstones[availability_id] = tombstone_entry(row)
            self._orphan_ids.append(availability_id)
            self._overdue_ids.append(availability_id)
            added.append(availability_id)
        return added

    def add_closed_jobs(self, count: int = 1) -> list[str]:
        """Add unavailable lifecycle rows with valid tombstones (not planned)."""
        added: list[str] = []
        for _ in range(count):
            index = self._next_index()
            availability_id = f"availability_closed_{index:04d}"
            row = make_store_row(availability_id, index=index, source=self.source)
            entry = lifecycle_entry_for_row(
                row,
                status="likely_removed",
                availability_status="unavailable",
                unavailable_at=self.now,
                closure_origin="source_absent",
                evidence_kind="source_absent",
                extra={"availabilityCheckedAt": self.now, "availabilityVerifiedAt": self.now},
            )
            self.lifecycle[f"job-{availability_id}"] = entry
            self.raw_tombstones[availability_id] = tombstone_entry(row)
            self._closed_ids.append(availability_id)
            added.append(availability_id)
        return added

    def add_archived_jobs(self, count: int = 1) -> list[str]:
        """Add archived unavailable lifecycle rows with valid tombstones."""
        added: list[str] = []
        for _ in range(count):
            index = self._next_index()
            availability_id = f"availability_archived_{index:04d}"
            row = make_store_row(availability_id, index=index, source=self.source)
            entry = lifecycle_entry_for_row(
                row,
                status="archived",
                availability_status="unavailable",
                unavailable_at=self.now,
                closure_origin="source_absent",
                evidence_kind="source_absent",
                extra={
                    "availabilityCheckedAt": self.now,
                    "availabilityVerifiedAt": self.now,
                    "archivedAt": self.now,
                },
            )
            self.lifecycle[f"job-{availability_id}"] = entry
            self.raw_tombstones[availability_id] = tombstone_entry(row)
            self._archived_ids.append(availability_id)
            added.append(availability_id)
        return added

    def _write_raw_tombstone(self, availability_id: str, row: Mapping[str, Any], kind: str) -> None:
        if kind == "valid":
            self.raw_tombstones[availability_id] = tombstone_entry(row)
            return
        if kind == "missing":
            self.raw_tombstones[availability_id] = {
                "retiredAt": STORE_TIME,
                "reason": "source_absent",
            }
            return
        if kind == "empty":
            self.raw_tombstones[availability_id] = {
                "retiredAt": STORE_TIME,
                "reason": "source_absent",
                "canonicalRow": {},
            }
            return
        if kind == "mismatch":
            other_id = f"{availability_id}_mismatched"
            mismatch_row = make_store_row(other_id, index=self._next_index(), source=self.source)
            self.raw_tombstones[availability_id] = tombstone_entry(mismatch_row)
            return
        raise ValueError(f"unknown tombstone shape: {kind}")

    def seed_direct_checkpoints(
        self, availability_ids: Sequence[str], *, kind: str = "direct_closed", checked_at: str = ""
    ) -> None:
        """Record pre-existing direct checkpoints (plan ordering / state files)."""
        for availability_id in availability_ids:
            self._checkpoints[str(availability_id)] = {
                "availabilityId": str(availability_id),
                "checkedAt": checked_at or STORE_TIME,
                "kind": kind,
                "confidence": "definitive",
            }

    def write_tombstones(self, *, updated_at: str | None = None) -> None:
        payload = {
            "schemaVersion": 1,
            "updatedAt": updated_at or self.now,
            "rows": self.raw_tombstones,
        }
        (self.data_dir / TOMBSTONE_NAME).write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    def write_checkpoints(self, *, updated_at: str | None = None) -> None:
        if not self._checkpoints:
            return
        payload = {
            "schemaVersion": 1,
            "updatedAt": updated_at or self.now,
            "rows": list(self._checkpoints.values()),
        }
        (self.data_dir / CHECKPOINT_NAME).write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8",
        )

    def build(
        self,
        *,
        plan_time: str = PLAN_TIME,
        write_plan: bool = True,
        write_tombstones: bool = True,
        write_feed: bool = True,
    ) -> StoreShape:
        """Write the store artifacts (feed, lifecycle, tombstones, plan, SQLite)."""
        if write_feed:
            self._write_feed_artifacts()
        write_job_lifecycle_state(self.data_dir / LIFECYCLE_NAME, self.lifecycle)
        self.write_tombstones(updated_at=self.now)
        if not write_tombstones:
            (self.data_dir / TOMBSTONE_NAME).unlink(missing_ok=True)
        self.write_checkpoints()
        (self.data_dir / REPORT_NAME).write_text(
            json.dumps(
                {
                    "runId": "seed-run",
                    "finishedAt": self.now,
                    "summary": {"outputCount": len(self.feed_rows)},
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        with BaluffoStore(self.data_dir) as storage:
            if self.sqlite:
                storage.set_authority_mode("jobsFeed", "sqlite", reason="shape-fixture")
                JobRuntimeStore(storage).replace_feed(
                    run_id="seed-run",
                    rows=list(self.feed_rows),
                )
            else:
                # The default authority for a fresh runtime store is sqlite;
                # JSON-mode fixtures must opt out explicitly or the sweep fails
                # closed looking for a published generation that does not exist.
                storage.set_authority_mode("jobsFeed", "json", reason="shape-fixture-json")
        plan: dict[str, Any] = {}
        if write_plan:
            plan = build_availability_sweep_plan(
                self.lifecycle,
                None,
                finished_at=plan_time,
                direct_checkpoints={
                    "schemaVersion": 1,
                    "rows": list(self._checkpoints.values()),
                },
            )
            (self.data_dir / PLAN_NAME).write_text(
                json.dumps(plan, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
        plan_ids = [
            str(row.get("availabilityId") or "")
            for row in plan.get("rows") or []
            if isinstance(row, dict)
        ]
        return StoreShape(
            data_dir=self.data_dir,
            sqlite=self.sqlite,
            feed_ids=list(self._feed_ids),
            merged_away_ids=list(self._merged_away_ids),
            orphan_ids=list(self._orphan_ids),
            bad_tombstone_ids=dict(self._bad_tombstone_ids),
            overdue_ids=list(self._overdue_ids),
            closed_ids=list(self._closed_ids),
            archived_ids=list(self._archived_ids),
            plan=plan,
            plan_ids=plan_ids,
        )

    def _write_feed_artifacts(self) -> None:
        feed_path = self.data_dir / FEED_NAME
        write_atomic_if_changed(
            feed_path,
            json.dumps(self.feed_rows, ensure_ascii=False, separators=(",", ":")),
        )
        light_rows = [
            {field_name: row.get(field_name, "") for field_name in LIGHTWEIGHT_OUTPUT_FIELDS}
            for row in self.feed_rows
        ]
        write_atomic_if_changed(
            self.data_dir / LIGHT_FEED_NAME,
            json.dumps(light_rows, ensure_ascii=False, separators=(",", ":")),
        )
        write_atomic_if_changed(
            self.data_dir / STARTUP_FEED_NAME,
            json.dumps(light_rows[:10], ensure_ascii=False, separators=(",", ":")),
        )
        write_pipeline_rows_sidecar(feed_path, self.feed_rows)


def write_sweep_progress_shape(
    data_dir: Path,
    *,
    plan: Mapping[str, Any],
    completed_ids: Sequence[str] = (),
    pending_ids: Sequence[str] = (),
    state: str = "stopped",
    left_reason: str = "",
    run_id: str = "sweep_prior",
    pipeline_run_id: str = "pipeline_prior",
    closed_count: int = 0,
    plan_created_at: str = "",
) -> dict[str, Any]:
    """Write a sweep-progress fixture consistent with ``plan``."""
    plan_ids = [
        str(row.get("availabilityId") or "")
        for row in plan.get("rows") or []
        if isinstance(row, dict)
    ]
    completed = [str(item) for item in completed_ids]
    pending = [str(item) for item in pending_ids]
    if not pending and not completed:
        pending = list(plan_ids)
    planned_count = len(completed) + len(pending)
    checked_count = len(completed)
    left_count = 0 if state == "completed" else len(pending)
    payload = {
        "schemaVersion": 1,
        "state": state,
        "runId": run_id,
        "pipelineRunId": pipeline_run_id,
        "planCreatedAt": plan_created_at or str(plan.get("createdAt") or ""),
        "waveStartedAt": STORE_TIME,
        "startedAt": STORE_TIME,
        "updatedAt": STORE_TIME,
        "finishedAt": STORE_TIME if state in {"completed", "stopped"} else "",
        "mode": str(plan.get("mode") or "enforced"),
        "plannedCount": planned_count,
        "checkedCount": checked_count,
        "closedCount": int(closed_count),
        "leftCount": left_count,
        "leftReason": str(left_reason),
        "completedIds": [] if state == "completed" else completed,
        "pendingIds": [] if state == "completed" else pending,
    }
    (Path(data_dir) / PROGRESS_NAME).write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    return payload


def make_jobs_feed_context(
    data_dir: Path,
    *,
    now: str = CHECK_TIME,
    log: Callable[..., None] | None = None,
) -> JobsFeedContext:
    return JobsFeedContext(
        data_dir=Path(data_dir),
        jobs_fetch_report=Path(data_dir) / REPORT_NAME,
        now_iso=lambda: now,
        bridge_log=log or (lambda *_args, **_kwargs: None),
        save_json_atomic=lambda _path, _payload: None,
    )


def publish_feed_to_sqlite(data_dir: Path, report: Mapping[str, Any]) -> dict[str, Any]:
    """Mirror the published JSON feed into the SQLite authority."""
    context = make_jobs_feed_context(data_dir)
    result = project_jobs_feed_for_pipeline(context, dict(report))
    return result if isinstance(result, dict) else {}


def run_real_pipeline(
    data_dir: Path,
    *,
    loaders: Sequence[tuple[str, Callable[..., list[dict[str, Any]]]]],
    seed_from_existing_output: bool = True,
    run_id: str = "pipeline_shape_flow",
) -> dict[str, Any]:
    """Run the real pipeline with explicit loaders on ``data_dir``."""
    return jobs_fetcher_module.run_pipeline(
        output_dir=Path(data_dir),
        run_id=run_id,
        source_loaders=list(loaders),
        seed_from_existing_output=seed_from_existing_output,
        preserve_previous_on_empty=False,
        force_refresh_all=True,
        show_progress=False,
        max_workers=1,
    )


def read_pipeline_report(data_dir: Path) -> dict[str, Any]:
    payload = read_json(Path(data_dir) / REPORT_NAME, {})
    return payload if isinstance(payload, dict) else {}


def dedupe_pair_loader(
    pair_count: int = 2,
    *,
    solo_count: int = 1,
    prefix: str = "shape",
) -> Callable[..., list[dict[str, Any]]]:
    """Build a loader whose rows dedupe in pairs plus a few solo rows.

    Each pair has two different ``jobLink``/source ids but one shared
    ``dedupKey``, title, and company.  The canonicalizer assigns one
    availability id per observed URL, so the fetch observes two lifecycle rows
    per pair while the published feed keeps only one: the real merged-away
    shape.
    """
    rows: list[dict[str, Any]] = []
    for index in range(pair_count):
        title = f"Gameplay Programmer Pair {index}"
        common = {
            "dedupKey": f"{prefix}-pair-{index}",
            "title": title,
            "company": f"{prefix.title()} Studio",
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "sector": "Games",
            "profession": "gameplay-programmer",
            "description": "Gameplay role used by the pipeline flow fixture.",
            "postedAt": "2026-12-01T08:00:00+00:00",
        }
        base = CanonicalJob.from_mapping(
            {
                **common,
                "jobLink": f"https://pipeline.example.test/jobs/{prefix}-pair-{index}-a",
                "source": f"{prefix}_source",
                "sourceJobId": f"{prefix}-pair-{index}-a",
            }
        ).to_dict()
        merged_away = {
            **base,
            "jobLink": f"https://pipeline.example.test/jobs/{prefix}-pair-{index}-b",
            "source": f"{prefix}_source_alt",
            "sourceJobId": f"{prefix}-pair-{index}-b",
        }
        rows.extend([base, merged_away])
    for index in range(solo_count):
        rows.append(
            CanonicalJob.from_mapping(
                {
                    "dedupKey": f"{prefix}-solo-{index}",
                    "title": f"Level Designer Solo {index}",
                    "company": f"{prefix.title()} Studio",
                    "city": "Remote",
                    "country": "Remote",
                    "workType": "Remote",
                    "contractType": "Full-time",
                    "jobLink": f"https://pipeline.example.test/jobs/{prefix}-solo-{index}",
                    "sector": "Games",
                    "profession": "level-designer",
                    "description": "Level design role used by the pipeline flow fixture.",
                    "source": f"{prefix}_source",
                    "sourceJobId": f"{prefix}-solo-{index}",
                    "postedAt": "2026-12-01T08:00:00+00:00",
                }
            ).to_dict()
        )

    def loader(**_: object) -> list[dict[str, Any]]:
        return [dict(row) for row in rows]

    return loader


def wait_for_sweep(service: Any, *, timeout_s: float = 60.0) -> bool:
    """Wait until the sweep thread clears (terminal progress is written)."""
    import time

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if getattr(service, "_sweep_thread", None) is None:
            return True
        time.sleep(0.01)
    return False


# ── store inspection and agreement checks ─────────────────────────────


def _candidate_path(path: Path) -> Path | None:
    """Return the storage candidate that exists for a gzip-backed name."""
    path = Path(path)
    if path.suffix == ".gz":
        return path if path.exists() else None
    gz = path.with_name(path.name + ".gz")
    if gz.exists():
        return gz
    return path if path.exists() else None


_MISSING = object()


def _content_digest(data_dir: Path, name: str) -> str:
    """Hash logical JSON content, not gzip bytes (gzip headers vary per write)."""
    candidate = _candidate_path(data_dir / name)
    if candidate is None:
        return "<absent>"
    if name.endswith(".rows.jsonl.gz"):
        try:
            with gzip.open(candidate, mode="rt", encoding="utf-8") as handle:
                rows = [json.loads(line) for line in handle if line.strip()]
        except (OSError, EOFError, ValueError, zlib.error):
            return "<unreadable>"
        text = json.dumps(rows, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
    payload = read_json(candidate, _MISSING)
    if payload is _MISSING:
        return "<unreadable>"
    text = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def store_snapshot(data_dir: Path) -> dict[str, Any]:
    """Capture the authoritative store state that rollback must leave unchanged.

    Progress and direct checkpoints are intentionally excluded: progress
    records the failed stop and checkpoints are pre-commit evidence kept on
    purpose when an apply fails.  Content is compared logically so a gzip
    re-write of unchanged JSON does not look like a store change.
    """
    data_dir = Path(data_dir)
    tracked = (
        FEED_NAME,
        LIGHT_FEED_NAME,
        STARTUP_FEED_NAME,
        f"{FEED_NAME}.rows.jsonl.gz",
        LIFECYCLE_NAME,
        TOMBSTONE_NAME,
        HISTORY_NAME,
        PLAN_NAME,
    )
    files: dict[str, str] = {}
    for name in tracked:
        files[name] = _content_digest(data_dir, name)
    sqlite_state: dict[str, Any] = {}
    if (data_dir / SQLITE_NAME).exists():
        with BaluffoStore(data_dir) as storage:
            runtime = JobRuntimeStore(storage)
            rows = runtime.current_rows()
            sqlite_state = {
                "authorityModes": dict(storage.get_authority_modes()),
                "generation": runtime.current_generation(),
                "rowCount": len(rows),
                "rowsHash": jobs_feed_rows_hash(rows) if rows else "",
            }
    return {"files": files, "sqlite": sqlite_state}


def snapshot_changes(before: Mapping[str, Any], after: Mapping[str, Any]) -> list[str]:
    """Return human-readable differences between two store snapshots."""
    changes: list[str] = []
    before_files = dict(before.get("files") or {})
    after_files = dict(after.get("files") or {})
    for name in sorted(set(before_files) | set(after_files)):
        if before_files.get(name) != after_files.get(name):
            changes.append(f"file:{name}")
    before_sqlite = dict(before.get("sqlite") or {})
    after_sqlite = dict(after.get("sqlite") or {})
    for key in sorted(set(before_sqlite) | set(after_sqlite)):
        if before_sqlite.get(key) != after_sqlite.get(key):
            changes.append(f"sqlite:{key}")
    return changes


def _raw_tombstone_rows(data_dir: Path) -> dict[str, Any]:
    payload = read_json(Path(data_dir) / TOMBSTONE_NAME, {})
    rows = payload.get("rows") if isinstance(payload, dict) else None
    return rows if isinstance(rows, dict) else {}


def _raw_tombstone_problem(availability_id: str, entry: Any) -> str:
    """Cheap structural check for one raw tombstone entry (no per-row pydantic)."""
    if not isinstance(entry, dict):
        return "entry_not_object"
    canonical = entry.get("canonicalRow")
    if not isinstance(canonical, dict):
        return "canonical_row_missing"
    if not canonical:
        return "canonical_row_empty"
    missing = [field for field in REQUIRED_FIELDS if field not in canonical]
    if missing:
        return "canonical_row_incomplete"
    if str(canonical.get("availabilityId") or "").strip() != availability_id:
        return "availability tombstone identity mismatch"
    return ""


def store_agreement(
    data_dir: Path,
    *,
    allow_orphan_ids: Iterable[str] = (),
    allow_bad_tombstone_ids: Iterable[str] = (),
    expected_sqlite: bool | None = None,
    check_plan: bool = False,
) -> dict[str, Any]:
    """Check that feed, lifecycle, SQLite, and tombstones agree.

    Returns a dict with a ``checks`` map (each entry has ``ok`` and a detail
    payload) plus aggregate counts.  ``ok`` is True only when every check holds.
    """
    data_dir = Path(data_dir)
    allow_orphans = {str(item) for item in allow_orphan_ids if str(item)}
    allowed_bad = {str(item) for item in allow_bad_tombstone_ids if str(item)}

    feed_payload = read_json(data_dir / FEED_NAME, [])
    feed_rows = (
        [dict(row) for row in feed_payload if isinstance(row, dict)]
        if isinstance(feed_payload, list)
        else []
    )
    feed_ids = [str(row.get("availabilityId") or "") for row in feed_rows]
    feed_id_set = {item for item in feed_ids if item}
    feed_id_counts = Counter(item for item in feed_ids if item)
    duplicate_feed_ids = sorted(item for item, count in feed_id_counts.items() if count > 1)
    feed_not_available = [
        str(row.get("availabilityId") or "")
        for row in feed_rows
        if str(row.get("availabilityStatus") or "") != "available"
    ]

    lifecycle = read_job_lifecycle_state(data_dir / LIFECYCLE_NAME)
    lifecycle_by_id: dict[str, dict[str, Any]] = {}
    duplicate_lifecycle_ids: list[str] = []
    for entry in lifecycle.values():
        if not isinstance(entry, dict):
            continue
        availability_id = str(entry.get("availabilityId") or "")
        if not availability_id:
            continue
        if availability_id in lifecycle_by_id:
            duplicate_lifecycle_ids.append(availability_id)
            continue
        lifecycle_by_id[availability_id] = entry
    available_lifecycle_ids = {
        availability_id
        for availability_id, entry in lifecycle_by_id.items()
        if str(entry.get("availabilityStatus") or "available").strip().lower() == "available"
    }
    overdue_lifecycle_ids = {
        availability_id
        for availability_id, entry in lifecycle_by_id.items()
        if str(entry.get("availabilityStatus") or "").strip().lower() == "verification_overdue"
    }
    missing_in_lifecycle = sorted(feed_id_set - set(lifecycle_by_id))
    feed_lifecycle_not_available = sorted(
        availability_id
        for availability_id in feed_id_set
        if availability_id in lifecycle_by_id
        and str(lifecycle_by_id[availability_id].get("availabilityStatus") or "available")
        .strip()
        .lower()
        != "available"
    )
    available_outside_feed = sorted(available_lifecycle_ids - feed_id_set)
    unexpected_orphans = sorted(set(available_outside_feed) - allow_orphans)

    raw_tombstones = _raw_tombstone_rows(data_dir)
    malformed_tombstones: dict[str, str] = {}
    for availability_id, entry in raw_tombstones.items():
        if availability_id in allowed_bad:
            continue
        problem = _raw_tombstone_problem(availability_id, entry)
        if problem:
            malformed_tombstones[availability_id] = problem
    tombstone_ids = set(raw_tombstones)
    tombstone_feed_overlap = sorted(tombstone_ids & feed_id_set)
    tombstone_available_overlap = sorted((tombstone_ids & available_lifecycle_ids) - allowed_bad)
    tombstone_missing_lifecycle = sorted(tombstone_ids - set(lifecycle_by_id))

    sqlite_rows: list[dict[str, Any]] = []
    sqlite_ids: list[str] = []
    sqlite_generation = ""
    authority_modes: dict[str, Any] = {}
    sqlite_error = ""
    db_path = data_dir / SQLITE_NAME
    want_sqlite = bool(expected_sqlite) or (expected_sqlite is None and db_path.exists())
    if want_sqlite and not db_path.exists():
        sqlite_error = "database missing"
    elif want_sqlite:
        try:
            with BaluffoStore(data_dir) as storage:
                authority_modes = dict(storage.get_authority_modes())
                runtime = JobRuntimeStore(storage)
                sqlite_generation = runtime.current_generation()
                sqlite_rows = runtime.current_rows()
            sqlite_ids = [str(row.get("availabilityId") or "") for row in sqlite_rows]
        except Exception as exc:  # pragma: no cover - defensive fixture check
            sqlite_error = f"{type(exc).__name__}: {exc}"
    sqlite_id_set = {item for item in sqlite_ids if item}
    sqlite_missing = sorted(feed_id_set - sqlite_id_set)
    sqlite_extra = sorted(sqlite_id_set - feed_id_set)
    sqlite_not_available = [
        str(row.get("availabilityId") or "")
        for row in sqlite_rows
        if str(row.get("availabilityStatus") or "") != "available"
    ]
    feed_by_id = {
        str(row.get("availabilityId") or ""): row
        for row in feed_rows
        if str(row.get("availabilityId") or "")
    }
    sqlite_row_mismatches: list[str] = []
    for row in sqlite_rows:
        availability_id = str(row.get("availabilityId") or "")
        feed_row = feed_by_id.get(availability_id)
        if feed_row is None:
            continue
        for field_name in (
            "availabilityStatus",
            "jobLink",
            "title",
            "company",
            "status",
        ):
            if row.get(field_name) != feed_row.get(field_name):
                sqlite_row_mismatches.append(f"{availability_id}:{field_name}")
                break

    light_payload = read_json(data_dir / LIGHT_FEED_NAME, [])
    light_rows = (
        [row for row in light_payload if isinstance(row, dict)]
        if isinstance(light_payload, list)
        else []
    )
    light_ids = {str(row.get("availabilityId") or "") for row in light_rows}
    startup_payload = read_json(data_dir / STARTUP_FEED_NAME, [])
    startup_rows = (
        [row for row in startup_payload if isinstance(row, dict)]
        if isinstance(startup_payload, list)
        else []
    )
    startup_ids = {str(row.get("availabilityId") or "") for row in startup_rows}
    expected_startup_count = min(10, len(feed_rows))

    checks: dict[str, dict[str, Any]] = {
        "feed_unique": {"ok": not duplicate_feed_ids, "duplicates": duplicate_feed_ids},
        "feed_available": {"ok": not feed_not_available, "rows": feed_not_available},
        "lifecycle_available_overlap": {
            "ok": not duplicate_lifecycle_ids,
            "duplicates": duplicate_lifecycle_ids,
        },
        "feed_rows_in_lifecycle": {
            "ok": not missing_in_lifecycle and not feed_lifecycle_not_available,
            "missing": missing_in_lifecycle,
            "notAvailable": feed_lifecycle_not_available,
        },
        "available_lifecycle_backed_by_feed": {
            "ok": not unexpected_orphans,
            "count": len(available_outside_feed),
            "allowedCount": len(available_outside_feed) - len(unexpected_orphans),
            "unexpected": unexpected_orphans,
        },
        "tombstones_valid": {
            "ok": not malformed_tombstones,
            "count": len(raw_tombstones),
            "malformed": malformed_tombstones,
        },
        "tombstones_disjoint_from_feed": {
            "ok": not tombstone_feed_overlap,
            "overlap": tombstone_feed_overlap,
        },
        "tombstones_not_available_lifecycle": {
            "ok": not tombstone_available_overlap,
            "overlap": tombstone_available_overlap,
        },
        "tombstones_have_lifecycle": {
            "ok": not tombstone_missing_lifecycle,
            "missing": tombstone_missing_lifecycle,
        },
        "light_feed_matches": {
            "ok": len(light_rows) == len(feed_rows) and light_ids == feed_id_set,
            "count": len(light_rows),
            "missing": sorted(feed_id_set - light_ids),
        },
        "startup_feed_matches": {
            "ok": len(startup_rows) == expected_startup_count
            and startup_ids <= feed_id_set
            and len(startup_rows) <= 10,
            "count": len(startup_rows),
        },
    }
    if want_sqlite:
        checks["sqlite_matches_feed"] = {
            "ok": not sqlite_error
            and not sqlite_missing
            and not sqlite_extra
            and not sqlite_row_mismatches,
            "error": sqlite_error,
            "count": len(sqlite_rows),
            "missing": sqlite_missing,
            "extra": sqlite_extra,
            "fieldMismatches": sqlite_row_mismatches[:20],
        }
        checks["sqlite_rows_available"] = {
            "ok": not sqlite_not_available,
            "rows": sqlite_not_available,
        }
        checks["sqlite_authority"] = {
            "ok": str(authority_modes.get("jobsFeed") or "").lower() == "sqlite",
            "mode": str(authority_modes.get("jobsFeed") or ""),
        }
        checks["sqlite_generation"] = {
            "ok": bool(sqlite_generation.strip()),
            "generation": sqlite_generation,
        }
    if check_plan:
        plan_payload = read_json(data_dir / PLAN_NAME, {})
        plan_rows = (plan_payload.get("rows") if isinstance(plan_payload, dict) else None) or []
        plan_ids = {
            str(row.get("availabilityId") or "") for row in plan_rows if isinstance(row, dict)
        }
        lifecycle_with_link = {
            availability_id
            for availability_id, entry in lifecycle_by_id.items()
            if str(entry.get("availabilityStatus") or "available").strip().lower()
            in {"available", "verification_overdue"}
            and str(entry.get("jobLink") or "").strip()
        }
        checks["plan_matches_lifecycle"] = {
            "ok": plan_ids == lifecycle_with_link,
            "count": len(plan_ids),
            "missing": sorted(lifecycle_with_link - plan_ids),
            "extra": sorted(plan_ids - lifecycle_with_link),
        }

    problems = [name for name, result in checks.items() if not result.get("ok")]
    return {
        "ok": not problems,
        "problems": problems,
        "checks": checks,
        "counts": {
            "feed": len(feed_rows),
            "lifecycle": len(lifecycle_by_id),
            "availableLifecycle": len(available_lifecycle_ids),
            "overdueLifecycle": len(overdue_lifecycle_ids),
            "tombstones": len(raw_tombstones),
            "sqlite": len(sqlite_rows) if want_sqlite else 0,
            "sqliteGeneration": sqlite_generation,
            "availableOutsideFeed": len(available_outside_feed),
        },
        "feedIds": feed_ids,
        "availableOutsideFeed": available_outside_feed,
        "authorityModes": authority_modes,
    }


def sweep_progress_check(
    data_dir: Path,
    *,
    expected_planned: int | None = None,
    expect_completed: bool = True,
    plan_ids: Sequence[str] | None = None,
    expected_failure_reason: str = "apply_failed",
) -> dict[str, Any]:
    """Check the sweep-progress state file for a clean or expected-failure outcome."""
    data_dir = Path(data_dir)
    progress_raw = read_json(data_dir / PROGRESS_NAME, {})
    progress = progress_raw if isinstance(progress_raw, dict) else {}
    plan_raw = read_json(data_dir / PLAN_NAME, {})
    plan = plan_raw if isinstance(plan_raw, dict) else {}
    plan_rows = plan.get("rows") or []
    plan_id_list = [
        str(row.get("availabilityId") or "") for row in plan_rows if isinstance(row, dict)
    ]
    if plan_ids is not None:
        plan_id_list = [str(item) for item in plan_ids]
    planned = int(progress.get("plannedCount") or 0)
    checked = int(progress.get("checkedCount") or 0)
    left = int(progress.get("leftCount") or 0)
    left_reason = str(progress.get("leftReason") or "")
    state = str(progress.get("state") or "")
    pending = [str(item) for item in progress.get("pendingIds") or []]
    completed = [str(item) for item in progress.get("completedIds") or []]
    expected = len(plan_id_list) if expected_planned is None else int(expected_planned)
    checks: dict[str, dict[str, Any]] = {
        "state_terminal": {
            "ok": state == "completed" if expect_completed else state in {"stopped", "failed"},
            "state": state,
        },
        "planned_matches_plan": {
            "ok": planned == expected,
            "plannedCount": planned,
            "planCount": expected,
        },
        "progress_plan_created_at_matches": {
            "ok": str(progress.get("planCreatedAt") or "") == str(plan.get("createdAt") or ""),
            "progressPlanCreatedAt": str(progress.get("planCreatedAt") or ""),
            "planCreatedAt": str(plan.get("createdAt") or ""),
        },
    }
    if expect_completed:
        checks["no_apply_failed"] = {
            "ok": left_reason not in {"apply_failed", "sweep_failed"},
            "leftReason": left_reason,
        }
        checks["checked_equals_planned"] = {
            "ok": checked == planned and left == 0,
            "checkedCount": checked,
            "leftCount": left,
        }
        checks["terminal_lists_cleared"] = {
            "ok": not pending and not completed,
            "pendingIds": len(pending),
            "completedIds": len(completed),
        }
    else:
        checks["stopped_reason_recorded"] = {
            "ok": left_reason == expected_failure_reason and left > 0 and state != "completed",
            "leftReason": left_reason,
            "leftCount": left,
        }
        checks["stopped_checked_accounting"] = {
            "ok": checked == len(completed) and left == planned - checked,
            "checkedCount": checked,
            "completedIds": len(completed),
        }
        checks["stopped_lists_partition_plan"] = {
            "ok": len(pending) == left
            and not (set(pending) & set(completed))
            and set(completed) <= set(plan_id_list)
            and set(pending) <= set(plan_id_list),
            "pendingCount": len(pending),
            "completedCount": len(completed),
        }
    problems = [name for name, result in checks.items() if not result.get("ok")]
    return {
        "ok": not problems,
        "problems": problems,
        "checks": checks,
        "progress": progress,
        "planCount": len(plan_id_list),
    }


__all__ = [
    "BAD_TOMBSTONE_KINDS",
    "CHECKPOINT_NAME",
    "CHECK_TIME",
    "FEED_NAME",
    "HISTORY_NAME",
    "LIFECYCLE_NAME",
    "LIGHT_FEED_NAME",
    "PLAN_NAME",
    "PLAN_TIME",
    "PROGRESS_NAME",
    "REPORT_NAME",
    "STARTUP_FEED_NAME",
    "STORE_TIME",
    "TOMBSTONE_NAME",
    "StoreShape",
    "StoreShapeBuilder",
    "closed_evidence",
    "dedupe_pair_loader",
    "fresh_check_time",
    "lifecycle_entry_for_row",
    "live_evidence",
    "make_jobs_feed_context",
    "make_store_row",
    "publish_feed_to_sqlite",
    "read_pipeline_report",
    "run_real_pipeline",
    "snapshot_changes",
    "store_agreement",
    "store_snapshot",
    "sweep_progress_check",
    "tombstone_entry",
    "wait_for_sweep",
    "write_sweep_progress_shape",
]
