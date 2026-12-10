"""Fixtures shared by the SQLite coverage-register apply tests.

Two files build the same things: the plan record, the verified payload, a real store
with a published generation, and the snapshot that proves a refusal wrote nothing.
Keeping one copy here is what makes "the previous generation survived" mean the same
thing in both files. The snapshot reads through `read_db_state`, the same accessor the
tool uses, so a test cannot disagree with the code about what the store holds.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from tools.coverage_register import main
from tools.coverage_registry_apply import BucketCounts, RegistryState, read_db_state

CODE_WIZARDS = {
    "name": "static_source::static:listing_url:https://careers.codewizards.io",
    "provider": "teamtailor",
    "tenant": "codewizards",
    "boardUrl": "https://careers.codewizards.io/jobs",
    "api": "",
    "jobs": 4,
    "decision": "repoint_provider",
}
PLAN_ID = "teamtailor:listing_url:https://careers.codewizards.io/jobs"


def row(index: int) -> dict[str, Any]:
    """A registry row, numbered so a fixture can hold distinct boards."""
    return {
        "id": f"greenhouse:slug:seed-{index}",
        "adapter": "greenhouse",
        "slug": f"seed-{index}",
        "name": f"Seed {index} (greenhouse)",
        "studio": f"Seed {index}",
        "registryState": "active",
    }


def seed_store(
    root: Path,
    active: Sequence[dict[str, Any]],
    *,
    tombstones: dict[str, dict[str, Any]] | None = None,
) -> Path:
    """Publish one generation into a fresh store, through the app's own writer."""
    from src.storage.baluffo_store import BaluffoStore
    from src.storage.source_registry_runtime import SourceRegistryRuntimeStore

    data_dir = root / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        # The storage edge: `replace_state` takes a plain bucket dict.
        SourceRegistryRuntimeStore(store).replace_state(
            state=RegistryState(active=tuple(active)).buckets(),
            tombstones=tombstones or {},
            reason="test_generation",
        )
    finally:
        store.close()
    return data_dir / "baluffo-runtime.db"


@dataclass(frozen=True)
class StoreSnapshot:
    """What a guard test compares before and after a refused run."""

    generation: str
    counts: BucketCounts


def snapshot(db_path: Path) -> StoreSnapshot:
    current = read_db_state(db_path)
    return StoreSnapshot(generation=current.generation, counts=current.counts())


def exports(data_dir: Path) -> list[str]:
    return sorted(path.name for path in data_dir.glob("source-registry-*"))


def run_plan(root: Path, *, apply: bool, extra: list[str]) -> int:
    """Run the tool on one repoint plan whose single board is verified as collecting."""
    plan_path = root / "plan.json"
    plan_path.write_text(json.dumps([CODE_WIZARDS]), encoding="utf-8")
    verified_path = root / "verified.json"
    verified_path.write_text(
        json.dumps(
            {
                "results": [
                    {
                        "id": PLAN_ID,
                        "verdict": "collects",
                        "rows": 4,
                        "tenantProof": "board-endpoint",
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    argv = ["--from-plan", str(plan_path), "--verified", str(verified_path), *extra]
    if apply:
        argv.append("--apply")
    return main(argv)
