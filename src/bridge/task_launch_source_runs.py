"""Source-run SQLite mirror, rollback, and archive helpers.

Extracted from ``TaskLaunchApi``.  Every function is a standalone function
that takes an explicit ``SourceRunContext`` dependency bundle instead of
the whole ``TaskLaunchApi`` instance.  No coordinator import.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.bridge import storage_health as storage_health_mod
from src.storage.evidence_archive import EvidenceArchiveStore
from src.storage.source_runtime import SourceRuntimeStore


@dataclass(frozen=True)
class SourceRunContext:
    """Dependency bundle for source-run mirror / rollback helpers."""

    data_dir: Path
    jobs_fetch_report: Path
    now_iso: Callable[[], str]
    bridge_log: Callable[..., None]
    save_json_atomic: Callable[[Path, Any], None]
    record_storage_diagnostic: Callable[..., None] | None = None
    source_runtime_store_factory: Callable[[], Any] | None = None


# ── diagnostic recorder ─────────────────────────────────────────────


def _record_source_run_diagnostic(
    ctx: SourceRunContext,
    *,
    code: str,
    ok: bool,
    message: str = "",
    details: dict[str, Any] | None = None,
) -> None:
    recorder = ctx.record_storage_diagnostic
    if recorder is not None:
        recorder(
            surface="sourceRuns",
            code=code,
            ok=ok,
            message=message,
            details=dict(details or {}),
        )
        return
    storage_health_mod.record_storage_diagnostic(
        ctx.data_dir,
        surface="sourceRuns",
        code=code,
        ok=ok,
        message=message,
        details=dict(details or {}),
    )


# ── store helpers ───────────────────────────────────────────────────


def _open_source_runtime_store(ctx: SourceRunContext) -> Any | None:
    factory = ctx.source_runtime_store_factory
    if factory is not None:
        try:
            return factory()
        except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
            _record_source_run_diagnostic(
                ctx,
                code="source_runs_store_unavailable",
                ok=False,
                message=str(exc),
            )
            return None
    try:
        return SourceRuntimeStore(storage_health_mod.get_storage_store(ctx.data_dir))
    except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
        _record_source_run_diagnostic(
            ctx,
            code="source_runs_store_unavailable",
            ok=False,
            message=str(exc),
        )
        return None


def _source_runs_mode(ctx: SourceRunContext, runtime_store: Any) -> str:
    try:
        modes = runtime_store.store.get_authority_modes()
    except (AttributeError, RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
        _record_source_run_diagnostic(
            ctx,
            code="source_runs_authority_mode_unavailable",
            ok=False,
            message=str(exc),
        )
        return "json"
    return str((modes or {}).get("sourceRuns") or "json").strip().lower()


# ── parity / rollback ───────────────────────────────────────────────


def _source_parity_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "name": str(row.get("name") or "").strip(),
            "status": str(row.get("status") or "").strip().lower(),
            "adapter": str(row.get("adapter") or "").strip(),
            "fetchStrategy": str(row.get("fetchStrategy") or "").strip(),
            "studio": str(row.get("studio") or "").strip(),
            "fetchedCount": int(row.get("fetchedCount") or 0),
            "keptCount": int(row.get("keptCount") or 0),
            "lowConfidenceDropped": int(row.get("lowConfidenceDropped") or 0),
            "error": str(row.get("error") or "").strip(),
            "durationMs": int(row.get("durationMs") or 0),
        }
        for row in rows
        if isinstance(row, dict)
    ]


def _rollback_source_runs_to_json(
    ctx: SourceRunContext,
    runtime_store: Any,
    *,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    try:
        runtime_store.store.set_authority_mode("sourceRuns", "json", reason=code)
    except (AttributeError, RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
        message = f"{message}; rollback failed: {exc}"
    _record_source_run_diagnostic(
        ctx,
        code=code,
        ok=False,
        message=message,
        details=dict(details or {}),
    )


# ── archive / compact ───────────────────────────────────────────────


def _compact_source_rows(source_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep SQLite rows compact; the archive owns the full source details."""
    return [{key: value for key, value in row.items() if key != "details"} for row in source_rows]


# The terminal report is a compatibility/debug export, not the diagnostic store:
# SQLite keeps every source field except `details`, and the evidence archive owns
# the details. These are the only source fields the artifact needs to keep a
# usable source list and parity with the SQLite projection.
_LEAN_REPORT_SOURCE_KEYS = (
    "name",
    "status",
    "adapter",
    "fetchStrategy",
    "studio",
    "exclusionReason",
    "failureClass",
    "fetchedCount",
    "keptCount",
    "lowConfidenceDropped",
    "durationMs",
    "error",
)

_LEAN_REPORT_WORK_ITEM_KEYS = ("id", "name", "status", "durationMs", "error")

# Write-only dedup inputs: they feed `dedupEvidence` during finalize and are read
# by nothing after it, so the terminal export drops them.
_REPORT_SUMMARY_WRITE_ONLY_KEYS = (
    "currentRunMergedDedupKeys",
    "currentRunKnownMirrorPairDedupKeys",
)


def _lean_rows(rows: Any, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    if not isinstance(rows, list):
        return []
    return [{key: row[key] for key in keys if key in row} for row in rows if isinstance(row, dict)]


def _compact_report_payload(
    report: dict[str, Any],
    *,
    source_rows: list[dict[str, Any]],
    archive_entry: dict[str, Any] | None,
) -> dict[str, Any]:
    """Build the terminal compatibility export the bridge leaves on disk.

    `sourceFamilies` carry the child source rows the sweep aggregates and were the
    largest section of a terminal report; the artifact drops families with children
    because the evidence archive (and SQLite) own those rows, and the sweep
    hydrates them from the archive. Families without child rows (excluded sources)
    stay because nothing else in the artifact records them. `workItems` keep only
    identity/outcome fields: `progress` is a live-run payload and duplicated most
    of that section.
    """
    summary = dict(report.get("summary") or {})
    for key in _REPORT_SUMMARY_WRITE_ONLY_KEYS:
        summary.pop(key, None)
    families = [
        row
        for row in report.get("sourceFamilies") or []
        if isinstance(row, dict) and not row.get("details")
    ]
    source_runs: dict[str, Any] = {
        "format": "sqlite",
        "rowCount": len(source_rows),
        "familyRowCount": len(report.get("sourceFamilies") or []),
    }
    if archive_entry:
        source_runs["sourceDetailsArchive"] = archive_entry
    return {
        **dict(report),
        "sources": _lean_rows(source_rows, _LEAN_REPORT_SOURCE_KEYS),
        "sourceFamilies": families,
        "workItems": _lean_rows(report.get("workItems"), _LEAN_REPORT_WORK_ITEM_KEYS),
        "summary": summary,
        "sourceRuns": source_runs,
    }


def _write_source_details_archive(
    ctx: SourceRunContext,
    *,
    run_id: str,
    source_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    return EvidenceArchiveStore(ctx.data_dir).write_archive(
        run_id=run_id,
        kind="source-details",
        payload={
            "schemaVersion": 1,
            "runId": run_id,
            "sources": source_rows,
        },
    )


def _file_size(path: Path) -> int:
    try:
        return int(path.stat().st_size)
    except OSError:
        return 0


def _save_compact_fetch_report(
    ctx: SourceRunContext,
    report: dict[str, Any],
    *,
    source_rows: list[dict[str, Any]],
    archive_entry: dict[str, Any] | None,
) -> None:
    compact_report = _compact_report_payload(
        report, source_rows=source_rows, archive_entry=archive_entry
    )
    # Measure the artifact itself: the writer pretty-prints, so a serialized
    # length would understate the file and re-encode a 25 MB report at closeout.
    size_before = _file_size(ctx.jobs_fetch_report)
    ctx.save_json_atomic(ctx.jobs_fetch_report, compact_report)
    entry = archive_entry or {}
    _record_source_run_diagnostic(
        ctx,
        code="fetch_report_compacted",
        ok=True,
        details={
            "rowCount": len(source_rows),
            "archivePath": str(entry.get("path") or ""),
            "archiveSizeBytes": int(entry.get("sizeBytes") or 0),
            "reportBytesBefore": size_before,
            "reportBytesAfter": _file_size(ctx.jobs_fetch_report),
        },
    )


# ── public mirror entry ────────────────────────────────────────────


def mirror_fetch_source_runs(ctx: SourceRunContext, report: dict[str, Any]) -> bool:
    run_id = str(report.get("runId") or "").strip()
    source_rows = [row for row in report.get("sources") or [] if isinstance(row, dict)]
    if not run_id or not source_rows:
        return False
    runtime_store = _open_source_runtime_store(ctx)
    if runtime_store is None:
        return False
    mode = _source_runs_mode(ctx, runtime_store)
    if mode not in {"shadow", "sqlite"}:
        return False
    compact_marker = report.get("sourceRuns")
    if isinstance(compact_marker, dict) and compact_marker.get("format") == "sqlite":
        # This artifact is the compact export this bridge already wrote. Re-mirroring
        # it would replace rich SQLite rows with lean ones and drop the archive ref
        # whenever the watcher retries a close after a transient downstream failure.
        _record_source_run_diagnostic(
            ctx,
            code="source_runs_already_mirrored",
            ok=True,
            details={"rowCount": int(compact_marker.get("rowCount") or 0)},
        )
        return True
    has_details = any(
        isinstance(row.get("details"), list) and row.get("details") for row in source_rows
    )
    rows_for_sqlite = source_rows
    evidence_ref: dict[str, Any] = {"reportPath": str(ctx.jobs_fetch_report)}
    archive_entry: dict[str, Any] = {}
    if mode == "sqlite" and has_details:
        try:
            archive_entry = _write_source_details_archive(
                ctx, run_id=run_id, source_rows=source_rows
            )
            rows_for_sqlite = _compact_source_rows(source_rows)
            evidence_ref = {"sourceDetailsArchive": archive_entry}
        except (RuntimeError, OSError, TypeError, ValueError) as exc:
            # Keep the full rows if the archive could not be written: never make
            # the SQLite copy compact by silently discarding its evidence.
            _record_source_run_diagnostic(
                ctx,
                code="source_details_archive_failed",
                ok=False,
                message=str(exc),
            )
    try:
        runtime_store.upsert_source_runs(
            run_id=run_id,
            rows=rows_for_sqlite,
            evidence_ref=evidence_ref,
        )
        parity_reader = getattr(runtime_store, "source_runs_for_parity", None)
        if callable(parity_reader):
            sqlite_rows = parity_reader(run_id=run_id, expected_count=len(rows_for_sqlite))
        else:
            sqlite_rows = runtime_store.source_runs(
                run_id=run_id, limit=max(1, len(rows_for_sqlite))
            )
        if _source_parity_rows(sqlite_rows) != _source_parity_rows(rows_for_sqlite):
            _rollback_source_runs_to_json(
                ctx,
                runtime_store,
                code="source_runs_projection_mismatch",
                message="SQLite source_runs projection did not match fetch report JSON",
                details={
                    "jsonCount": len(rows_for_sqlite),
                    "sqliteCount": len(sqlite_rows),
                },
            )
            return False
        _record_source_run_diagnostic(
            ctx,
            code="source_runs_projection_match",
            ok=True,
            details={"rowCount": len(rows_for_sqlite)},
        )
        if mode == "sqlite" and (not has_details or archive_entry):
            _save_compact_fetch_report(
                ctx,
                report,
                source_rows=source_rows,
                archive_entry=archive_entry or None,
            )
        return mode == "sqlite"
    except (RuntimeError, OSError, sqlite3.Error, TypeError, ValueError) as exc:
        _rollback_source_runs_to_json(
            ctx,
            runtime_store,
            code="source_runs_shadow_write_failed",
            message=str(exc),
        )
        return False


# ── re-exports for coordinator thin wrappers ───────────────────────

__all__ = [
    "SourceRunContext",
    "_open_source_runtime_store",
    "_record_source_run_diagnostic",
    "_rollback_source_runs_to_json",
    "_source_runs_mode",
    "mirror_fetch_source_runs",
]
