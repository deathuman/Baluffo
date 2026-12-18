"""Pin the canonical Riot Games and 11 Bit Studios seed rows."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

from src.bridge.source_registry_data_fixes_sync import (
    ASTAGON_APEX_ID,
    ASTAGON_WWW_ID,
    ASTAGON_WWW_ROW,
    CRITICAL_REFLEX_BAMBOOHR_ID,
    CRITICAL_REFLEX_BAMBOOHR_ROW,
    CRITICAL_REFLEX_STATIC_ID,
)
from src.bridge.source_registry_seed_sync import (
    BIT11_RECRUITEE_ID,
    CANONICAL_ACTIVE_ROWS,
    RETIRED_ROWS,
    RIOT_GREENHOUSE_ID,
)
from src.source_discovery.probe import validate_candidate_for_probe

ROOT = Path(__file__).resolve().parents[1]
ACTIVE_SEED = ROOT / "data" / "defaults" / "source-registry-active.seed.json"
PENDING_SEED = ROOT / "data" / "defaults" / "source-registry-pending.seed.json"


def _rows(path: Path) -> list[dict[str, Any]]:
    return cast(list[dict[str, Any]], json.loads(path.read_text(encoding="utf-8")))


def test_seed_has_canonical_riot_and_11bit_provider_rows() -> None:
    rows = _rows(ACTIVE_SEED)
    by_id = {str(row.get("id") or ""): row for row in rows}

    for canonical in CANONICAL_ACTIVE_ROWS:
        row = by_id[str(canonical["id"])]
        assert row == canonical
        assert validate_candidate_for_probe(row) == (True, "")

    riot = by_id[RIOT_GREENHOUSE_ID]
    assert riot["adapter"] == "greenhouse"
    assert riot["company"] == "Riot Games"
    assert riot["studio"] == "Riot Games"
    assert riot["slug"] == "riotgames"
    assert riot["jobsFound"] == 192
    assert riot["confidence"] == "high"

    bit11 = by_id[BIT11_RECRUITEE_ID]
    assert bit11["adapter"] == "recruitee"
    assert bit11["company"] == "11 Bit Studios"
    assert bit11["studio"] == "11 Bit Studios"
    assert bit11["subdomain"] == "11bitstudios"
    assert bit11["careersUrl"] == "https://11bitstudios.recruitee.com/"
    assert bit11["jobsFound"] == 7
    assert bit11["confidence"] == "high"


def test_seed_has_no_legacy_or_other_riot_11bit_rows() -> None:
    allowed_ids = {RIOT_GREENHOUSE_ID, BIT11_RECRUITEE_ID}
    for path in (ACTIVE_SEED, PENDING_SEED):
        rows = _rows(path)
        ids = {str(row.get("id") or "") for row in rows}
        assert ids.isdisjoint(RETIRED_ROWS)
        for row in rows:
            blob = json.dumps(row, ensure_ascii=False).lower()
            if "riotgames" in blob or "11bitstudios" in blob:
                assert str(row.get("id") or "") in allowed_ids
                assert str(row.get("adapter") or "") in {"greenhouse", "recruitee"}


def test_seed_has_one_astragon_row_and_critical_reflex_on_bamboohr() -> None:
    active_rows = _rows(ACTIVE_SEED)
    active_by_id = {str(row.get("id") or ""): row for row in active_rows}
    assert active_by_id[ASTAGON_WWW_ID] == ASTAGON_WWW_ROW
    assert ASTAGON_APEX_ID not in active_by_id
    assert active_by_id[CRITICAL_REFLEX_BAMBOOHR_ID] == CRITICAL_REFLEX_BAMBOOHR_ROW
    assert active_by_id[CRITICAL_REFLEX_BAMBOOHR_ID]["adapter"] == "bamboohr"
    assert CRITICAL_REFLEX_STATIC_ID not in active_by_id
    for path in (ACTIVE_SEED, PENDING_SEED):
        ids = {str(row.get("id") or "") for row in _rows(path)}
        assert ids.isdisjoint({ASTAGON_APEX_ID, CRITICAL_REFLEX_STATIC_ID})
    collisions = json.loads(
        (ROOT / "data" / "defaults" / "source-registry-known-url-collisions.json").read_text(
            encoding="utf-8"
        )
    )
    assert "astragon.com/company/vacancies" not in collisions
