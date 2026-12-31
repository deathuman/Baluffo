from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

try:
    from tools.repo_health import inventory_common as _inventory
except ImportError:  # direct script execution puts this directory on sys.path
    import inventory_common as _inventory

ROOT = Path(__file__).resolve().parents[2]
EXPECTED_FACADE_IMPORT_COUNT = 2

FACADE_MODULES = {
    "src.ship.desktop_update",
    "src.ship.desktop_updater",
}

CATEGORIES = {
    "compatibility-root",
    "root-binding-owner",
    "packaged-smoke-runtime",
    "updater-helper-consumer",
    "test-compat",
    "packaging-build",
    "tooling",
}

CLASSIFIED_IMPORTS: dict[str, set[str]] = {
    "tests/test_desktop_updater_entrypoint.py": {"test-compat"},
    "tests/test_desktop_updater_exception_ratchet.py": {"test-compat"},
}

LEAF_FACADE_IMPORT_ALLOWLIST: set[str] = set()

_LABEL = "Desktop update facade inventory"
_ENTITY = "Desktop update facade"
_ALLOWLIST_MESSAGE = "Leaf Python module imports desktop update facade outside allowlist"


@dataclass(frozen=True)
class DesktopUpdateFacadeImport(_inventory.PathModuleLineCategoriesRow):
    """One desktop-update facade import, with its consumer classification."""

    path: str
    module: str
    line: int
    categories: tuple[str, ...]


def _spec(repo_root: Path) -> _inventory.ImportInventorySpec:
    return _inventory.ImportInventorySpec(
        row_type=DesktopUpdateFacadeImport,
        label=_LABEL,
        entity=_ENTITY,
        count_hint=(
            "Update EXPECTED_FACADE_IMPORT_COUNT and review facade consumer classifications."
        ),
        expected_count=EXPECTED_FACADE_IMPORT_COUNT,
        classified=CLASSIFIED_IMPORTS,
        known_categories=frozenset(CATEGORIES),
        allowlist=frozenset(LEAF_FACADE_IMPORT_ALLOWLIST),
        allowlist_message=_ALLOWLIST_MESSAGE,
        include_categories=True,
        facade_targets=frozenset(FACADE_MODULES),
        facade_parent="src.ship",
    )


_ENTRYPOINTS = _inventory.import_inventory_entrypoints(
    spec_builder=_spec,
    root=ROOT,
    description="Inventory desktop update facade imports.",
    check_flag_help="Fail if facade inventory drifted.",
)
collect_desktop_update_facade_inventory = _ENTRYPOINTS.collect
check_desktop_update_facade_inventory = _ENTRYPOINTS.check
main = _ENTRYPOINTS.main


if __name__ == "__main__":
    raise SystemExit(main())
