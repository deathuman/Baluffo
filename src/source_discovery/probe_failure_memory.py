"""Bounded probe-failure memory for source discovery probes.

AI boundary owns: probe-failure classification, per-identity consecutive-failure
tracking, and the bounded quarantine window that stops re-probing certain
certainties every cycle.
AI boundary implement in: this leaf; probe orchestration stays in
orchestrator_probe.py and candidate gating stays in orchestrator_generation.py.
AI boundary search before contracts: probe orchestration, candidate gating,
config thresholds, and probe failure tests.
AI boundary verify: ``npm run lint:repo-guardrails`` plus
``tests/source_discovery/test_probe_failure_memory.py``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.shared.dead_listing import (
    DEAD_LISTING_CLASSIFICATION,
    DEAD_LISTING_ERROR,
    dead_listing_kept_count,
    is_dead_listing_page,
)
from src.shared.utils import now_iso

from . import config as discovery_config_module

PROBE_FAILURE_MEMORY_FILENAME = "source-discovery-probe-failures.json"

_HTTP_4XX_ERROR_RE = re.compile(r"client error '4\d\d|http error 4\d\d", re.IGNORECASE)
_DNS_ERROR_RE = re.compile(
    r"name or service not known|no address associated|errno -[235]", re.IGNORECASE
)
_SSL_ERROR_RE = re.compile(r"certificate verify failed|sslv3[-_ ]?alert|ssl:", re.IGNORECASE)

# A probe that reached the board and counted zero jobs. Deliberately its own class
# rather than something derived from an error string: these rows carry no error at all,
# which is exactly why they were never recorded and never evicted.
ZERO_JOBS_CLASS = "zero_jobs"
ZERO_JOBS_ERROR = "probe reached the board but found no jobs"

# A fetcher outcome that explicitly says the listing page is dead. One such outcome is
# proof enough: the board gets one quarantine window, not a three-strike wait.
DEAD_LISTING_CLASS = DEAD_LISTING_CLASSIFICATION

# Only deterministic outcome classes may quarantine a candidate. Timeouts, 5xx and
# resets are transient by nature and keep probing every run. ``zero_jobs`` is
# deterministic in the same sense: a board that repeatedly yields nothing to a probe
# that *did* reach it is not going to yield something next round.
_QUARANTINE_CLASSES = frozenset({"dns", "ssl", ZERO_JOBS_CLASS, DEAD_LISTING_CLASS})
_IMMEDIATE_QUARANTINE_CLASSES = frozenset({DEAD_LISTING_CLASS})

_STORE_MAX_ENTRIES = 5000


def classify_probe_failure_class(error: str) -> str:
    """Classify a probe error into a small stable class token.

    ``probe_miss`` and ``probe`` stage tokens from
    :func:`src.source_discovery.core_scoring.classify_probe_failure_stage`
    already distinguish URL-shape misses; this classifier adds the
    transport-level classes used for quarantine decisions.
    """
    text = str(error or "")
    if text.strip().lower() in {DEAD_LISTING_ERROR, DEAD_LISTING_CLASS}:
        return DEAD_LISTING_CLASS
    if text == ZERO_JOBS_ERROR:
        return ZERO_JOBS_CLASS
    if _DNS_ERROR_RE.search(text):
        return "dns"
    if _SSL_ERROR_RE.search(text):
        return "ssl"
    if _HTTP_4XX_ERROR_RE.search(text[:120]):
        return "4xx"
    return "other"


def record_zero_jobs(
    memory: ProbeFailureMemory | None, identity: str, *, at: str | None = None
) -> dict[str, Any] | None:
    """Record a probe that succeeded but found no jobs, as its own failure class.

    A probe zero is **not** an answer -- the repo's rule is that the signal is
    positive-only -- so this deliberately does not classify the board as empty. It
    records a *repeated* zero-yield outcome so the existing time-boxed quarantine can
    stop re-probing it, and the board returns to the queue when the window expires.

    Without this, such a board has no exit. `should_queue_candidate` admits a
    zero-jobs candidate on evidence score alone, which is the correct "a zero is not
    an answer" behaviour, but auto-approval then requires a positive job count and
    refuses it. Measured consequence: 21 such rows occupied every queue slot in every
    discovery round while 226 candidates the probe had already called healthy were
    starved behind them, so re-running discovery delivered nothing.
    """
    if memory is None:
        return None
    return memory.record_failure(identity=identity, error=ZERO_JOBS_ERROR, at=at or now_iso())


def record_dead_listing(
    memory: ProbeFailureMemory | None, identity: str, *, at: str | None = None
) -> dict[str, Any] | None:
    """Quarantine a board on its first dead-listing fetch outcome."""
    if memory is None:
        return None
    return memory.record_failure(identity=identity, error=DEAD_LISTING_ERROR, at=at or now_iso())


def _state_row_source_identity(row: Mapping[str, Any]) -> str:
    for key in ("sourceId", "sourceIdentity", "id"):
        value = str(row.get(key) or "").strip()
        if value:
            return value.lower()
    adapter = str(row.get("lastAdapter") or row.get("adapter") or "").strip().lower()
    for key in ("listingUrl", "sourceUrl", "listing_url", "board_url"):
        value = str(row.get(key) or "").strip()
        if adapter and value:
            return f"{adapter}:listing_url:{value}".lower()
    return ""


def dead_listing_identities(source_state_rows: Any) -> list[str]:
    """Collect source identities whose latest fetch left a dead listing with no jobs."""
    if isinstance(source_state_rows, Mapping):
        rows: Any = source_state_rows.values()
    else:
        rows = source_state_rows or ()
    identities: list[str] = []
    seen: set[str] = set()
    for raw in rows:
        if not isinstance(raw, Mapping):
            continue
        row = dict(raw)
        if not is_dead_listing_page(row) or dead_listing_kept_count(row) > 0:
            continue
        identity = _state_row_source_identity(row)
        if identity and identity not in seen:
            seen.add(identity)
            identities.append(identity)
    return identities


def _report_entry_is_dead_listing(row: Mapping[str, Any]) -> bool:
    if dead_listing_kept_count(dict(row)) > 0:
        return False
    failure_class = (
        str(row.get("failureClass") or row.get("failureBucket") or row.get("classification") or "")
        .strip()
        .lower()
    )
    if failure_class == DEAD_LISTING_CLASS:
        return True
    for key in ("error", "lastError"):
        if str(row.get(key) or "").strip().lower().endswith(DEAD_LISTING_ERROR):
            return True
    return is_dead_listing_page(dict(row))


def _report_dead_entries(report: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    entries = [report]
    details = report.get("details")
    if isinstance(details, list):
        entries.extend(detail for detail in details if isinstance(detail, Mapping))
    return [entry for entry in entries if _report_entry_is_dead_listing(entry)]


def _report_dead_identity(
    report: Mapping[str, Any],
    entry: Mapping[str, Any],
    *,
    state_by_name: Mapping[str, Mapping[str, Any]],
) -> str:
    for source in (entry, report):
        for key in ("sourceId", "sourceIdentity", "id"):
            value = str(source.get(key) or "").strip().lower()
            if value:
                return value
    for source in (entry, report):
        name = str(source.get("name") or "").strip()
        if not name:
            continue
        if name.startswith("static_source::"):
            return name.removeprefix("static_source::").strip().lower()
        state_row = state_by_name.get(name)
        if state_row is not None:
            identity = _state_row_source_identity(state_row)
            if identity:
                return identity
    return ""


def dead_listing_identities_from_reports(source_reports: Any, source_state_rows: Any) -> list[str]:
    """Collect dead-listing identities from this fetch run's source reports only."""
    state_by_name: dict[str, Mapping[str, Any]] = {}
    state_items: list[tuple[Any, Any]] = (
        list(source_state_rows.items()) if isinstance(source_state_rows, Mapping) else []
    )
    for name, raw in state_items:
        if isinstance(raw, Mapping):
            state_by_name[str(name).strip()] = raw
    identities: list[str] = []
    seen: set[str] = set()
    for raw_report in source_reports or ():
        if not isinstance(raw_report, Mapping):
            continue
        for entry in _report_dead_entries(raw_report):
            identity = _report_dead_identity(raw_report, entry, state_by_name=state_by_name)
            if identity and identity not in seen:
                seen.add(identity)
                identities.append(identity)
    return identities


def quarantine_dead_listing_state_rows(
    source_state_rows: Any,
    *,
    source_reports: Any = None,
    data_dir: Path,
    at: str | None = None,
) -> dict[str, int]:
    """Record dead-listing fetcher outcomes into the discovery probe quarantine store."""
    identities = (
        dead_listing_identities_from_reports(source_reports, source_state_rows)
        if source_reports is not None
        else dead_listing_identities(source_state_rows)
    )
    if not identities:
        return {
            "deadListingRows": 0,
            "quarantined": 0,
            "newlyQuarantined": 0,
            "storeEntries": 0,
        }
    memory = ProbeFailureMemory(store_path(Path(data_dir)))
    before = set(memory.quarantine_index())
    for identity in identities:
        record_dead_listing(memory, identity, at=at)
    after = memory.quarantine_index()
    flush_stats = memory.flush()
    return {
        "deadListingRows": len(identities),
        "quarantined": sum(1 for identity in identities if identity in after),
        "newlyQuarantined": sum(
            1 for identity in identities if identity in after and identity not in before
        ),
        "storeEntries": int(flush_stats.get("entries") or 0),
    }


def _retention_sort_key(record: Mapping[str, Any], *, at: str) -> tuple[int, str]:
    failure_class = str(record.get("failureClass") or "")
    quarantined = is_quarantine_class(failure_class) and _quarantine_active(dict(record), at=at)
    return (1 if quarantined else 0, str(record.get("lastFailureAt") or ""))


def is_quarantine_class(failure_class: str) -> bool:
    """Whether a failure class is deterministic enough to quarantine a candidate."""
    return str(failure_class or "").strip().lower() in _QUARANTINE_CLASSES


def quarantine_threshold() -> int:
    """Consecutive same-class failures before a quarantine starts (config-backed)."""
    try:
        return max(1, int(discovery_config_module.PROBE_FAILURE_QUARANTINE_THRESHOLD))
    except (AttributeError, TypeError, ValueError):
        return 3


def memory_retention_days() -> int:
    """Quarantine/record retention window in days (config-backed)."""
    try:
        return max(1, int(discovery_config_module.PROBE_FAILURE_MEMORY_RETENTION_DAYS))
    except (AttributeError, TypeError, ValueError):
        return 45


def memory_filename() -> str:
    """Store file name inside the data dir (config-backed)."""
    return str(
        getattr(
            discovery_config_module,
            "PROBE_FAILURE_MEMORY_FILENAME",
            PROBE_FAILURE_MEMORY_FILENAME,
        )
    )


def store_path(data_dir: Path) -> Path:
    """Store location for a data dir (resolves config-backed file name)."""
    return Path(data_dir) / memory_filename()


def _parse_iso_ts(value: Any) -> float:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return 0.0
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.timestamp()


def _parse_retention_days(raw: Any) -> int:
    try:
        return max(1, int(raw))
    except (TypeError, ValueError):
        return memory_retention_days()


def _retention_cutoff_s(retention_days: int) -> float:
    return datetime.now(UTC).timestamp() - max(1, int(retention_days)) * 86400.0


def _quarantine_expired(record: dict[str, Any], *, cutoff_s: float) -> bool:
    last_failure_s = _parse_iso_ts(record.get("lastFailureAt"))
    return last_failure_s > 0 and last_failure_s < cutoff_s


def prune_store(
    store: dict[str, Any],
    *,
    retention_days: int | None = None,
) -> dict[str, dict[str, Any]]:
    """Prune stale/malformed records from a raw loaded store, bounded.

    Args:
        store: raw loaded store dict keyed by identity.
        retention_days: optional retention window override (tests).

    Returns:
        A pruned copy of the store keyed by identity.
    """
    days = _parse_retention_days(retention_days)
    cutoff_s = _retention_cutoff_s(days)
    kept: dict[str, dict[str, Any]] = {}
    for identity, record in (store or {}).items():
        if not isinstance(record, dict):
            continue
        if not str(record.get("failureClass") or ""):
            continue
        if _quarantine_expired(record, cutoff_s=cutoff_s):
            continue
        kept[str(identity)] = record
    return kept


def load_store(path: Path, *, retention_days: int | None = None) -> dict[str, dict[str, Any]]:
    """Load the bounded failure-memory store from disk, pruning stale records."""
    from src.source_registry import load_json_object

    raw = load_json_object(Path(path), default={})
    if not isinstance(raw, dict):
        return {}
    return prune_store(raw, retention_days=retention_days)


def _quarantine_active(record: dict[str, Any], *, at: str) -> bool:
    until = str(record.get("quarantinedUntil") or "")
    return bool(until) and _parse_iso_ts(until) >= _parse_iso_ts(at)


class ProbeFailureMemory:
    """Run-scoped probe-failure memory with a single flush at finalize time.

    The store loads once when the run starts and persists once when the run
    finalizes; probe-time recording stays in-memory to avoid per-candidate disk
    writes on slow storage.
    """

    def __init__(self, path: Path, *, retention_days: int | None = None) -> None:
        self.path = Path(path)
        self._retention_days = _parse_retention_days(retention_days)
        self._records: dict[str, dict[str, Any]] = load_store(
            self.path, retention_days=self._retention_days
        )

    def quarantine_index(self) -> dict[str, dict[str, Any]]:
        """Active quarantine records at load time, for candidate gating."""
        now = now_iso()
        return {
            str(identity): record
            for identity, record in self._records.items()
            if is_quarantine_class(str(record.get("failureClass") or ""))
            and _quarantine_active(record, at=now)
        }

    def record_failure(
        self, *, identity: str, error: str, at: str | None = None
    ) -> dict[str, Any] | None:
        """Record one probe failure; returns the record when a quarantine starts.

        The consecutive counter resets on success or class change, so a
        candidate with a *different* problem is always probed again. When the
        count reaches ``quarantine_threshold()`` for a quarantine class (DNS or
        SSL), the record is stamped ``quarantinedUntil`` (last failure plus the
        retention window) and returned so the caller can log it.
        """
        identity = str(identity or "").strip()
        if not identity:
            return None
        failure_class = classify_probe_failure_class(error)
        prior = self._records.get(identity)
        count = 1
        if isinstance(prior, dict) and str(prior.get("failureClass") or "") == failure_class:
            count = max(1, int(prior.get("consecutiveCount") or 0)) + 1
        record: dict[str, Any] = {
            "failureClass": failure_class,
            "consecutiveCount": count,
            "lastError": str(error or "")[:300],
            "lastFailureAt": at or now_iso(),
        }
        threshold = 1 if failure_class in _IMMEDIATE_QUARANTINE_CLASSES else quarantine_threshold()
        if count >= threshold and is_quarantine_class(failure_class):
            record["quarantinedUntil"] = _quarantine_until_ts(
                record["lastFailureAt"], self._retention_days
            )
        self._records[identity] = record
        return record if record.get("quarantinedUntil") else None

    def clear_identity(self, identity: str) -> None:
        """Drop one identity's failure record (after a successful probe)."""
        self._records.pop(str(identity or "").strip(), None)

    def flush(self) -> dict[str, int]:
        """Persist the store atomically, pruned and bounded; returns write stats."""
        from src.source_registry import save_json_atomic

        pruned = prune_store(self._records, retention_days=self._retention_days)
        now = now_iso()
        bounded_items = sorted(
            pruned.items(),
            key=lambda item: _retention_sort_key(item[1], at=now),
            reverse=True,
        )[:_STORE_MAX_ENTRIES]
        payload = dict(bounded_items)
        save_json_atomic(self.path, payload)
        return {"entries": len(payload), "droppedOverQuota": max(0, len(pruned) - len(payload))}


def _quarantine_until_ts(failure_at: str, retention_days: int) -> str:
    base_s = _parse_iso_ts(failure_at)
    if base_s <= 0:
        return ""
    until = datetime.fromtimestamp(base_s + max(1, int(retention_days)) * 86400.0, tz=UTC)
    return until.isoformat()
