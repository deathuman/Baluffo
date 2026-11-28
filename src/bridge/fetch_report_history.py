"""Read-only lookup of one fetch-report history slot by runId.

AI boundary owns: bounded, digest-addressed reads of one fetch-report history slot.
AI boundary implement in: this leaf for slot selection, size caps, and payload validation;
route response wiring stays in get_fetch_report.py.
AI boundary search before contracts: fetch-report route leaves, the report history slot
writer, and bridge route inventory.
AI boundary verify: `npm run lint:repo-guardrails` plus the focused history-route test.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from src.report_history_slots import FETCH_REPORT_HISTORY_DIR_NAME, run_id_slot_component

FETCH_REPORT_HISTORY_SLOT_STEM = "jobs-fetch-report"
# A real full report measured 35 MiB uncompressed / 1.8 MiB gzipped; the caps
# leave headroom while still refusing a decompression bomb or a runaway payload.
MAX_HISTORY_SLOT_COMPRESSED_BYTES = 8 * 1024 * 1024
MAX_HISTORY_SLOT_UNCOMPRESSED_BYTES = 64 * 1024 * 1024
MAX_HISTORY_RUN_ID_CHARS = 120


class FetchReportHistorySlotError(Exception):
    """A matched slot exists but cannot be served within the read-only bounds."""

    def __init__(self, message: str, *, status: int) -> None:
        super().__init__(message)
        self.status = status


def _newest_history_slot(history_dir: Path, component: str) -> Path | None:
    """The most recently written slot for one digest component, if any."""
    try:
        candidates = list(
            history_dir.glob(f"{FETCH_REPORT_HISTORY_SLOT_STEM}-{component}-*.json.gz")
        )
    except OSError:
        return None
    slots: list[tuple[float, str, Path]] = []
    for candidate in candidates:
        try:
            if candidate.is_file():
                slots.append((candidate.stat().st_mtime, candidate.name, candidate))
        except OSError:
            continue
    return max(slots)[2] if slots else None


def _load_history_slot_payload(slot: Path) -> dict[str, Any]:
    """Read one slot within both decompression caps and return its JSON object."""
    try:
        compressed_size = slot.stat().st_size
    except OSError as exc:
        raise FetchReportHistorySlotError("history slot is unreadable", status=500) from exc
    if compressed_size > MAX_HISTORY_SLOT_COMPRESSED_BYTES:
        raise FetchReportHistorySlotError(
            "history slot exceeds the compressed size cap", status=413
        )
    try:
        with gzip.open(slot, mode="rb") as handle:
            raw = handle.read(MAX_HISTORY_SLOT_UNCOMPRESSED_BYTES + 1)
    except (OSError, EOFError) as exc:
        raise FetchReportHistorySlotError("history slot is unreadable", status=500) from exc
    if len(raw) > MAX_HISTORY_SLOT_UNCOMPRESSED_BYTES:
        raise FetchReportHistorySlotError(
            "history slot exceeds the uncompressed size cap", status=413
        )
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FetchReportHistorySlotError("history slot is not valid JSON", status=500) from exc
    if not isinstance(payload, dict):
        raise FetchReportHistorySlotError("history slot is not a JSON object", status=500)
    return payload


def read_fetch_report_history_slots(
    *,
    data_dir: Path,
    max_slots: int,
) -> list[tuple[str, dict[str, Any]]]:
    """The newest history slots, bounded, each read within the same size caps.

    This is a corpus scan rather than a runId lookup: one unreadable or malformed
    slot is skipped instead of raising, because a single bad file must not hide
    the rest of the window. Results are newest-first.
    """
    limit = max(0, int(max_slots))
    if limit <= 0:
        return []
    history_dir = Path(data_dir) / FETCH_REPORT_HISTORY_DIR_NAME
    try:
        candidates = list(history_dir.glob(f"{FETCH_REPORT_HISTORY_SLOT_STEM}-*.json.gz"))
    except OSError:
        return []
    entries: list[tuple[float, str, Path]] = []
    for candidate in candidates:
        try:
            if candidate.is_file():
                entries.append((candidate.stat().st_mtime, candidate.name, candidate))
        except OSError:
            continue
    slots: list[tuple[str, dict[str, Any]]] = []
    for _mtime, name, path in sorted(entries, reverse=True)[:limit]:
        try:
            slots.append((name, _load_history_slot_payload(path)))
        except FetchReportHistorySlotError:
            continue
    return slots


def read_fetch_report_history_slot(
    *,
    data_dir: Path,
    run_id: str,
) -> tuple[str, dict[str, Any]] | None:
    """Return ``(slot filename, payload)`` for the newest digest-matched slot.

    The requested runId never reaches a path: only its 16-hex-char digest
    component does. A single slot is returned per call. The slot's own payload
    is re-checked against the requested runId before it is served, so a file
    copied or renamed under the wrong digest cannot masquerade as another run.

    Returns ``None`` when no slot matches. Raises
    ``FetchReportHistorySlotError`` when a match is unreadable, not one JSON
    object, mismatched, or larger than either decompression cap.
    """
    cleaned = str(run_id or "").strip()
    component = run_id_slot_component(cleaned)
    if not component:  # blank runId: no digest, so nothing to match
        return None
    slot = _newest_history_slot(Path(data_dir) / FETCH_REPORT_HISTORY_DIR_NAME, component)
    if slot is None:
        return None
    payload = _load_history_slot_payload(slot)
    if str(payload.get("runId") or "").strip() != cleaned:
        raise FetchReportHistorySlotError(
            "history slot payload does not match the requested runId", status=409
        )
    return slot.name, payload
