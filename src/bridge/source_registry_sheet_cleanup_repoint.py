"""Read-only duplicate checks for sheet-cleanup URL repoints.

Cleanup repoints a dead sheet URL to a verified live target. It must not create a
second row for a board that an active/pending registry row or the curated coverage
catalogue already serves. This leaf owns that cleanup-specific matching; shared
board identity stays in ``src.source_registry_board_identity``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, NamedTuple

from src.source_discovery.config import load_curated_coverage_boards
from src.source_registry_board_identity import board_hosts, board_identity
from src.source_registry_identity import source_family_key, source_identity
from src.source_registry_provider_hosts import provider_adapters_for_url


class _RepointEntry(NamedTuple):
    source_id: str
    state: str
    identity: str
    hosts: frozenset[str]
    adapter: str
    family: str


class RepointIndex(NamedTuple):
    entries: tuple[_RepointEntry, ...]
    adapters: frozenset[str]


def _repoint_adapter(row: Mapping[str, Any]) -> str:
    return str(row.get("adapter") or "").strip().lower()


def _safe_board_identity(row: Mapping[str, Any]) -> str:
    try:
        return board_identity(row)
    except (TypeError, ValueError):
        return ""


def _board_entry(row: Mapping[str, Any], state: str, source_id: str) -> _RepointEntry:
    try:
        hosts = frozenset(board_hosts(row))
    except (TypeError, ValueError):
        hosts = frozenset()
    return _RepointEntry(
        source_id=source_id,
        state=state,
        identity=_safe_board_identity(row),
        hosts=hosts,
        adapter=_repoint_adapter(row),
        family=source_family_key(dict(row)),
    )


def _curated_board_entries(
    curated_boards: Sequence[Mapping[str, Any]],
) -> tuple[_RepointEntry, ...]:
    entries: list[_RepointEntry] = []
    for item in curated_boards:
        entry = _board_entry(item, "curated", "")
        entries.append(entry._replace(source_id=f"curated:{entry.identity}"))
    return tuple(entries)


def _registry_board_entries(
    active_rows: Sequence[Mapping[str, Any]],
    pending_rows: Sequence[Mapping[str, Any]],
) -> list[_RepointEntry]:
    entries: list[_RepointEntry] = []
    for bucket, rows in (("active", active_rows), ("pending", pending_rows)):
        for candidate in rows or ():
            if not isinstance(candidate, Mapping):
                continue
            entries.append(_board_entry(candidate, bucket, source_identity(dict(candidate))))
    return entries


def _target_board_identities(
    target: str, adapters: set[str] | frozenset[str]
) -> tuple[set[str], bool]:
    provider_adapters = provider_adapters_for_url(target)
    identities: set[str] = set()
    candidates = [{"adapter": "static", "listing_url": target, "careersUrl": target}]
    candidates.extend(
        {"adapter": adapter, "listing_url": target, "careersUrl": target}
        for adapter in sorted(provider_adapters & adapters)
    )
    for candidate in candidates:
        identity = _safe_board_identity(candidate)
        if identity:
            identities.add(identity)
    return identities, bool(provider_adapters)


def _repoint_match(entry: _RepointEntry) -> dict[str, str]:
    return {"matchedSourceId": entry.source_id, "matchedState": entry.state}


def _target_host(target: str) -> str:
    try:
        return next(iter(board_hosts({"listing_url": target})), "")
    except (TypeError, ValueError):
        return ""


def _eligible_entries(entries: Sequence[_RepointEntry], source_id: str) -> list[_RepointEntry]:
    return [
        entry
        for entry in entries
        if entry.state == "curated" or entry.source_id.casefold() != source_id
    ]


def _identity_match(
    entries: Sequence[_RepointEntry], target_identities: set[str]
) -> dict[str, str] | None:
    for entry in entries:
        if entry.identity and entry.identity in target_identities:
            return _repoint_match(entry)
    return None


def _host_match(entries: Sequence[_RepointEntry], target_host: str) -> dict[str, str] | None:
    for entry in entries:
        if target_host in entry.hosts:
            return _repoint_match(entry)
    return None


def _family_match(entries: Sequence[_RepointEntry], family: str) -> dict[str, str] | None:
    for entry in entries:
        if entry.adapter not in {"", "static"} and entry.family == family:
            return _repoint_match(entry)
    return None


def build_repoint_index(
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
    curated_boards: Sequence[Mapping[str, Any]] | None = None,
) -> RepointIndex:
    """Build the board index once for a batch of repoint duplicate checks."""
    registry_entries = _registry_board_entries(active_rows, pending_rows)
    curated_rows = load_curated_coverage_boards() if curated_boards is None else curated_boards
    entries = (*registry_entries, *_curated_board_entries(curated_rows))
    adapters = frozenset(entry.adapter for entry in entries if entry.adapter)
    return RepointIndex(entries=tuple(entries), adapters=adapters)


def find_repoint_duplicate_in_index(
    row: Mapping[str, Any],
    target: str,
    index: RepointIndex,
) -> dict[str, str] | None:
    """Check one repoint target against an already-built board index."""
    target = str(target or "").strip()
    if not target:
        return None
    source_id = source_identity(dict(row)).casefold()
    entries = index.entries
    eligible = _eligible_entries(entries, source_id)
    target_identities, is_provider_target = _target_board_identities(target, index.adapters)
    match = _identity_match(eligible, target_identities)
    if match is not None:
        return match
    if _repoint_adapter(row) != "static":
        return None
    target_host = _target_host(target)
    if target_host and not is_provider_target:
        match = _host_match(eligible, target_host)
        if match is not None:
            return match
    family = source_family_key(dict(row))
    if not family:
        return None
    return _family_match(eligible, family)


def find_repoint_duplicate(
    row: Mapping[str, Any],
    target: str,
    *,
    active_rows: Sequence[Mapping[str, Any]] = (),
    pending_rows: Sequence[Mapping[str, Any]] = (),
    curated_boards: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, str] | None:
    """Report an existing or shared board that already covers a repoint target.

    Checks active/pending registry rows and the curated coverage catalogue by board
    identity first. Static rows also match by host on ordinary sites, or by studio
    family against an existing provider board. Shared multi-tenant provider hosts
    never match by host alone: only the same provider tenant counts there.
    Malformed unrelated rows are skipped instead of blocking cleanup.
    """
    if not str(target or "").strip():
        return None
    index = build_repoint_index(
        active_rows=active_rows,
        pending_rows=pending_rows,
        curated_boards=curated_boards,
    )
    return find_repoint_duplicate_in_index(row, target, index)
