from src import admin_bridge
from src.jobs.common.contracts_dedup_review_state import read_dedup_review_state_artifact
from src.jobs.common.contracts_source_policy_review_state import (
    read_source_policy_review_state_artifact,
)
from tests.helpers.ports import ADMIN_BRIDGE_TEST_PORT


def test_configure_runtime_paths_seeds_missing_review_state(admin_bridge_entrypoint_root):
    data_dir = admin_bridge_entrypoint_root / "review-state-runtime-data"
    cfg = admin_bridge.RuntimeConfig(
        root=admin_bridge_entrypoint_root,
        data_dir=data_dir,
        host="127.0.0.1",
        port=ADMIN_BRIDGE_TEST_PORT,
        log_format="human",
        log_level="info",
        quiet_requests=False,
    )
    admin_bridge.configure_runtime_paths(cfg)

    dedup_state, dedup_warning = read_dedup_review_state_artifact(
        data_dir / "dedup-review-state.json"
    )
    policy_state, policy_warning = read_source_policy_review_state_artifact(
        data_dir / "source-policy-review-state.json"
    )
    assert dedup_warning == ""
    assert dedup_state["summary"]["totalPairs"] == 0
    assert policy_warning == ""
    assert policy_state["summary"]["totalPairs"] == 0
