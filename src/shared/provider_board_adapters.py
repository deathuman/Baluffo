"""Adapter families whose fetch result belongs to individual boards.

These adapters fetch many registry rows behind one loader.  Their report
``details`` are the board results, and their source-state entries are keyed by
the board name (registry identity), not by the family loader name.  A family
loader must therefore not be circuit-broken as one unit: the per-board state
owns the failure count and quarantine.
"""

from __future__ import annotations

# Registry adapters whose details are boards.  ``bamboohr``/``workday`` use the
# structured listing runner, ``dayforce``/``phenom``/``oracle_hcm`` use registry
# entry runners, and the rest use the provider API plugins.  All of them already
# write one entry report per registry row.
BOARD_LEVEL_PROVIDER_ADAPTERS: frozenset[str] = frozenset(
    {
        "ashby",
        "bamboohr",
        "breezy",
        "dayforce",
        "dover",
        "greenhouse",
        "jazzhr",
        "lever",
        "oracle_hcm",
        "personio",
        "phenom",
        "pinpoint",
        "recruitee",
        "smartrecruiters",
        "teamtailor",
        "workable",
        "workday",
    }
)


def is_board_level_provider_adapter(adapter: object) -> bool:
    """True when ``adapter`` fetches boards behind one family loader."""
    return str(adapter or "").strip().lower() in BOARD_LEVEL_PROVIDER_ADAPTERS


__all__ = ["BOARD_LEVEL_PROVIDER_ADAPTERS", "is_board_level_provider_adapter"]
