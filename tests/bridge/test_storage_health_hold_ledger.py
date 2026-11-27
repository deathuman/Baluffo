from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from src.bridge import storage_health as storage_health_mod
from src.bridge.storage_health import (
    close_storage_stores,
    get_storage_store,
    set_storage_compaction_hold,
    storage_compaction_hold_status,
)


def test_storage_compaction_hold_status_names_the_run_and_its_growth(
    tmp_path: Path, monkeypatch
) -> None:
    try:
        get_storage_store(tmp_path)
        monkeypatch.setenv("BALUFFO_STORAGE_HOLD_BUDGET_S", "900")
        monkeypatch.setenv("BALUFFO_STORAGE_HOLD_BUDGET_BYTES", "1024")
        sizes = iter(
            [
                {"databaseBytes": 1_000, "walBytes": 100, "shmBytes": 0},
                {"databaseBytes": 5_000, "walBytes": 2_100, "shmBytes": 0},
            ]
        )
        monkeypatch.setattr(storage_health_mod, "_runtime_db_file_sizes", lambda _dir: next(sizes))
        started = (datetime.now(UTC) - timedelta(minutes=20)).isoformat()
        set_storage_compaction_hold(
            True,
            runs=[
                {
                    "runId": "fetch_debt_check",
                    "taskType": "fetch",
                    "startedAt": started,
                    "stage": "fetching_sources",
                    "taskProgress": {
                        "phaseKey": "fetching_sources",
                        "phaseLabel": "Fetching sources",
                        "ratio": 0.5,
                        "counts": {"processed": 30, "total": 60},
                    },
                }
            ],
        )

        hold = storage_compaction_hold_status(tmp_path)

        assert hold["held"] is True
        assert hold["heldBy"]["runIds"] == ["fetch_debt_check"]
        assert hold["heldBy"]["stageLabel"] == "Fetching sources"
        assert hold["heldForS"] >= 19 * 60
        assert hold["debt"] == {
            "databaseGrowthBytes": 4_000,
            "walGrowthBytes": 2_000,
            "growthBytes": 6_000,
        }
        assert hold["exceeded"] == ["time", "growth"]
        assert hold["overBudget"] is True
        assert hold["heldBy"]["etaS"] == round(hold["heldForS"], 1)
    finally:
        set_storage_compaction_hold(False)
        close_storage_stores()


def test_storage_compaction_hold_ledger_attaches_a_late_start_row(tmp_path: Path) -> None:
    try:
        get_storage_store(tmp_path)
        # The start path takes the gate before its ledger row exists.
        set_storage_compaction_hold(True)
        started = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()

        storage_health_mod.record_storage_compaction_hold_runs(
            [{"runId": "fetch_late", "taskType": "fetch", "startedAt": started}]
        )
        hold = storage_compaction_hold_status(tmp_path)

        assert hold["heldBy"]["runIds"] == ["fetch_late"]
        assert hold["heldForS"] >= 4 * 60
    finally:
        set_storage_compaction_hold(False)
        close_storage_stores()


def test_storage_compaction_hold_status_is_empty_when_released(tmp_path: Path) -> None:
    try:
        get_storage_store(tmp_path)
        set_storage_compaction_hold(True)
        set_storage_compaction_hold(False)

        hold = storage_compaction_hold_status(tmp_path)

        assert hold["held"] is False
        assert hold["overBudget"] is False
        assert hold["exceeded"] == []
        assert hold["debt"]["growthBytes"] == 0
    finally:
        close_storage_stores()
