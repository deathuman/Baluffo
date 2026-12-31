from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

try:
    from tools.repo_health import inventory_common as _inventory
except ImportError:  # direct script execution puts this directory on sys.path
    import inventory_common as _inventory

ROOT = Path(__file__).resolve().parents[2]
EXPECTED_FACADE_IMPORT_COUNT = 1

FACADE_MODULE = "src.ship.update_manager"

CATEGORIES = {
    "test-compat",
    "test-api",
    "tooling",
}

CLASSIFIED_IMPORTS: dict[str, set[str]] = {
    "tests/test_ship_update_manager_facade.py": {"test-compat"},
}

RUNTIME_IMPORT_ALLOWLIST: set[str] = set()

# Message wording is asserted verbatim by the tests and is the output of
# `--check`, so it lives here as data rather than being generated in the core.
_LABEL = "Update manager facade inventory"
_ENTITY = "Update manager facade"
_ALLOWLIST_MESSAGE = "Runtime Python module imports update manager facade outside allowlist"


@dataclass(frozen=True)
class UpdateManagerFacadeImport(_inventory.PathModuleLineCategoriesRow):
    """One ``src.ship.update_manager`` import, with its consumer classification."""

    path: str
    module: str
    line: int
    categories: tuple[str, ...]


def _spec(repo_root: Path) -> _inventory.ImportInventorySpec:
    return _inventory.ImportInventorySpec(
        row_type=UpdateManagerFacadeImport,
        label=_LABEL,
        entity=_ENTITY,
        count_hint=(
            "Update EXPECTED_FACADE_IMPORT_COUNT and review facade consumer classifications."
        ),
        expected_count=EXPECTED_FACADE_IMPORT_COUNT,
        classified=CLASSIFIED_IMPORTS,
        known_categories=frozenset(CATEGORIES),
        allowlist=frozenset(RUNTIME_IMPORT_ALLOWLIST),
        allowlist_message=_ALLOWLIST_MESSAGE,
        include_categories=True,
        facade_targets=frozenset({FACADE_MODULE}),
        facade_parent="src.ship",
    )


_ENTRYPOINTS = _inventory.import_inventory_entrypoints(
    spec_builder=_spec,
    root=ROOT,
    description="Inventory update manager facade imports.",
    check_flag_help="Fail if facade inventory drifted.",
)
collect_update_manager_facade_inventory = _ENTRYPOINTS.collect
check_update_manager_facade_inventory = _ENTRYPOINTS.check
main = _ENTRYPOINTS.main


if __name__ == "__main__":
    raise SystemExit(main())
