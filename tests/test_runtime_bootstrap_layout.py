"""The runtime-bootstrap layout and its model have one tested owner."""

from src.jobs.adapters import static_scrapy
from src.shared.runtime_bootstrap import (
    RUNTIME_BOOTSTRAP_PARTS,
    adapter_runner_path,
    adapter_source_root,
    runtime_root_for_source,
)
from src.ship.update_manager_paths import BOOTSTRAP_DIR_NAME


def test_updater_bootstrap_name_matches_the_runtime_bootstrap_layout() -> None:
    assert BOOTSTRAP_DIR_NAME == RUNTIME_BOOTSTRAP_PARTS[-1]


def test_the_adapter_shares_the_runtime_bootstrap_model() -> None:
    assert static_scrapy.adapter_runner_path is adapter_runner_path
    assert static_scrapy.adapter_source_root is adapter_source_root
    assert static_scrapy.runtime_root_for_source is runtime_root_for_source
