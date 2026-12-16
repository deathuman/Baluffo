from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src.jobs.common.contracts_dedup_review_state import normalize_dedup_review_state_artifact
from src.jobs.common.contracts_source_policy_review_state import (
    normalize_source_policy_review_state_artifact,
)


@dataclass(frozen=True)
class PipelinePaths:
    output_dir: Path
    json_path: Path
    light_json_path: Path
    startup_json_path: Path
    report_path: Path
    active_task_snapshot_path: Path
    success_cache_path: Path
    source_state_path: Path
    lifecycle_state_path: Path
    availability_history_path: Path
    availability_sweep_plan_path: Path
    availability_health_baseline_path: Path
    browser_fallback_queue_path: Path
    parser_regression_queue_path: Path
    source_policy_recommendations_path: Path
    source_policy_review_state_path: Path
    dedup_review_state_path: Path
    task_state_path: Path
    pending_registry_path: Path
    approval_state_path: Path
    registry_repair_review_path: Path


def build_pipeline_paths(output_dir: Path) -> PipelinePaths:
    root = Path(output_dir)
    root.mkdir(parents=True, exist_ok=True)
    return PipelinePaths(
        output_dir=root,
        json_path=root / "jobs-unified.json",
        light_json_path=root / "jobs-unified-light.json",
        startup_json_path=root / "jobs-unified-startup.json",
        report_path=root / "jobs-fetch-report.json",
        active_task_snapshot_path=root / "admin-active-task-snapshot.json",
        success_cache_path=root / "jobs-success-cache.json",
        source_state_path=root / "jobs-source-state.json",
        lifecycle_state_path=root / "jobs-lifecycle-state.json",
        availability_history_path=root / "jobs-availability-history.json",
        availability_sweep_plan_path=root / "jobs-availability-sweep-plan.json",
        availability_health_baseline_path=root / "jobs-availability-health-baseline.json",
        browser_fallback_queue_path=root / "jobs-browser-fallback-queue.json",
        parser_regression_queue_path=root / "jobs-parser-regression-queue.json",
        source_policy_recommendations_path=root / "source-policy-recommendations.json",
        source_policy_review_state_path=root / "source-policy-review-state.json",
        dedup_review_state_path=root / "dedup-review-state.json",
        task_state_path=root / "jobs-fetch-tasks.json",
        pending_registry_path=root / "source-registry-pending.json",
        approval_state_path=root / "source-approval-state.json",
        registry_repair_review_path=root / "registry-repair-review.json",
    )


def review_state_default_payloads() -> dict[str, dict[str, Any]]:
    """Canonical empty review-state artifacts for a fresh or repaired data dir."""
    return {
        "dedup-review-state.json": normalize_dedup_review_state_artifact({}),
        "source-policy-review-state.json": normalize_source_policy_review_state_artifact({}),
    }


def ensure_review_state_files(data_dir: Path) -> list[Path]:
    """Create missing review-state artifacts without touching existing files.

    Admin writes these files only after its first review action. Both pipeline
    finalize and Admin report readers treat an absent file as a warning, so a
    clean data dir would report the warning forever. Existing files, including
    malformed ones, are left untouched so this never destroys user data.
    """
    root = Path(data_dir)
    created: list[Path] = []
    for name, payload in review_state_default_payloads().items():
        target = root / name
        if target.exists():
            continue
        try:
            with target.open("x", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, indent=2, ensure_ascii=False))
        except OSError:
            continue
        created.append(target)
    return created
