"""The registry view every count reader shows.

The stored registry rows are not always the rows the app shows. A duplicate
identity collapses under one bucket (active > pending > rejected), and the safe
conflict automation demotes a weaker copy when a provider board already owns the
host. ``RegistryService.load_state`` applies that view on every read, but the
discovery publish used to store and report the rows it read, so a run could
report counts the registry tab never showed. This leaf owns the view so the
publish, the run report and every summary reader agree.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from src.shared.json_io import read_json_object
from src.source_registry_board_identity import board_hosts
from src.source_registry_identity import source_identity

# Actors that stamp a row when a person or the discovery run explicitly approves
# it. A safe demotion must not overrule an explicit approve unless another active
# row already serves the same board host.
EXPLICIT_APPROVE_ACTORS = frozenset(
    {"discovery_auto_approve", "registry_manual_approve", "registry_approve"}
)
# A static page is not a board feed: only a real provider row outranks an
# approved row on the same host.
NON_PROVIDER_ADAPTERS = frozenset({"", "static"})


def holds_explicit_approve(row: Mapping[str, Any]) -> bool:
    """True when a person or the discovery run approved this row itself."""
    actors = {
        str(row.get("stateChangedBy") or "").strip(),
        str(row.get("approvedBy") or "").strip(),
    }
    return bool(actors & EXPLICIT_APPROVE_ACTORS)


def provider_host_owners(active_rows: list[dict[str, Any]]) -> dict[str, str]:
    """The active provider board that serves each host, first row wins."""
    owners: dict[str, str] = {}
    for row in active_rows:
        adapter = str(row.get("adapter") or "").strip().lower()
        identity = source_identity(row)
        if not identity or adapter in NON_PROVIDER_ADAPTERS:
            continue
        for host in board_hosts(row):
            owners.setdefault(host, identity)
    return owners


def time_safe_demotion_protected_ids(
    state: Mapping[str, list[dict[str, Any]]],
) -> set[str]:
    """Ids an explicit approve owns, unless that host is already active.

    The protection stops at host identity: when another active row already
    serves the same host, the approved row is a second copy of a board that is
    already active, and the safe demotion may still retire it.
    """
    active_rows = [row for row in state.get("active") or [] if isinstance(row, dict)]
    owners = provider_host_owners(active_rows)
    protected: set[str] = set()
    for row in active_rows:
        identity = source_identity(row)
        if not identity or not holds_explicit_approve(row):
            continue
        weaker = any(owners.get(host) not in (None, identity) for host in board_hosts(row))
        if not weaker:
            protected.add(identity)
    return protected


def apply_registry_read_view(
    state: dict[str, list[dict[str, Any]]],
    source_state_payload: Mapping[str, Any] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return ``state`` as every reader shows it, safe automations applied."""
    # Imported lazily: src.source_registry re-exports this module, and the
    # bridge package imports src.source_registry during its own import.
    from src.bridge.registry_conflicts import apply_registry_conflict_safe_demotions

    result = apply_registry_conflict_safe_demotions(
        state,
        dict(source_state_payload or {}),
        protected_ids=time_safe_demotion_protected_ids(state),
    )
    return cast(dict[str, list[dict[str, Any]]], result["state"])


def load_source_state_payload(active_path: Path) -> dict[str, Any]:
    """The fetch evidence the safe automations read, beside the active export."""
    return read_json_object(Path(active_path).with_name("jobs-source-state.json"), {})


__all__ = [
    "EXPLICIT_APPROVE_ACTORS",
    "NON_PROVIDER_ADAPTERS",
    "apply_registry_read_view",
    "holds_explicit_approve",
    "load_source_state_payload",
    "provider_host_owners",
    "time_safe_demotion_protected_ids",
]
