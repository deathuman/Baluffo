"""Compatibility re-exports for the astragon and Critical Reflex registry fixes.

The migration engine lives in ``source_registry_seed_sync``. This module keeps the
historical constants and entry point importable without a second migration path.
"""

from __future__ import annotations

from src.bridge.source_registry_seed_sync import (
    ASTAGON_APEX_ID,
    ASTAGON_WWW_ID,
    ASTAGON_WWW_ROW,
    CRITICAL_REFLEX_BAMBOOHR_ID,
    CRITICAL_REFLEX_BAMBOOHR_ROW,
    CRITICAL_REFLEX_STATIC_ID,
    DATA_FIXES_CANONICAL_ACTIVE_ROWS,
    DATA_FIXES_CANONICAL_BY_ID,
    DATA_FIXES_MIGRATION_ID,
    DATA_FIXES_RETIRED_ROWS,
    run_data_fixes_sync,
)

MIGRATION_ID = DATA_FIXES_MIGRATION_ID
CANONICAL_ACTIVE_ROWS = DATA_FIXES_CANONICAL_ACTIVE_ROWS
CANONICAL_BY_ID = DATA_FIXES_CANONICAL_BY_ID
RETIRED_ROWS = DATA_FIXES_RETIRED_ROWS

__all__ = [
    "ASTAGON_APEX_ID",
    "ASTAGON_WWW_ID",
    "ASTAGON_WWW_ROW",
    "CANONICAL_ACTIVE_ROWS",
    "CANONICAL_BY_ID",
    "CRITICAL_REFLEX_BAMBOOHR_ID",
    "CRITICAL_REFLEX_BAMBOOHR_ROW",
    "CRITICAL_REFLEX_STATIC_ID",
    "MIGRATION_ID",
    "RETIRED_ROWS",
    "run_data_fixes_sync",
]
