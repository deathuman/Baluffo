"""Pin the canonical Riot Games and 11 Bit Studios seed rows."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

from src.source_discovery.probe import validate_candidate_for_probe

ROOT = Path(__file__).resolve().parents[1]
ACTIVE_SEED = ROOT / "data" / "defaults" / "source-registry-active.seed.json"
PENDING_SEED = ROOT / "data" / "defaults" / "source-registry-pending.seed.json"

RIOT_GREENHOUSE_ID = "greenhouse:slug:riotgames"
BIT11_RECRUITEE_ID = "recruitee:api_url:https://11bitstudios.recruitee.com/api/offers/"
CANONICAL_ACTIVE_ROWS: tuple[dict[str, Any], ...] = (
    {
        "name": "Riot Games (Greenhouse)",
        "studio": "Riot Games",
        "company": "Riot Games",
        "adapter": "greenhouse",
        "slug": "riotgames",
        "api_url": "https://boards-api.greenhouse.io/v1/boards/riotgames/jobs?content=true",
        "nlPriority": False,
        "discoveryMethod": "seed",
        "discoveryStage": "curated_seed",
        "careersUrl": "https://job-boards.greenhouse.io/riotgames",
        "evidenceScore": 46,
        "evidenceTypes": ["web_provider_url", "seed_curated"],
        "evidenceSource": "url",
        "sourceDirectoryEntryUrl": "https://job-boards.greenhouse.io/riotgames",
        "weakSignal": False,
        "id": RIOT_GREENHOUSE_ID,
        "discoveredAt": "2026-12-18T12:00:00+00:00",
        "score": 36,
        "reasons": ["evidence_signal", "live_jobs_detected"],
        "sampleCount": 192,
        "jobsFound": 192,
        "confidence": "high",
        "lastProbedAt": "2026-12-18T12:00:00+00:00",
        "deferred": False,
        "candidateState": "live",
        "rankScore": 61,
        "rankReasons": [
            "high_confidence",
            "jobs_found_bonus",
            "evidence_rank_bonus",
            "structured_batch_family",
            "existing_registry_match",
        ],
        "promotionLane": "structured_batch",
        "approvedAt": "2026-12-18T12:00:00+00:00",
        "approvedBy": "registry_seed_sync",
        "liveAt": "2026-12-18T12:00:00+00:00",
        "quarantinedAt": "",
        "quarantineReason": "",
        "deferCount": 0,
        "firstDeferredAt": "",
        "lastDeferredAt": "",
        "registryState": "active",
        "pendingReason": "",
        "stateChangedAt": "2026-12-18T12:00:00+00:00",
        "stateChangedBy": "registry_seed_sync",
        "lastPromotedAt": "2026-12-18T12:00:00+00:00",
        "lastDemotedAt": "",
        "enabledByDefault": True,
        "promotionReason": "structured_batch_family",
    },
    {
        "name": "11 Bit Studios (Recruitee)",
        "studio": "11 Bit Studios",
        "company": "11 Bit Studios",
        "adapter": "recruitee",
        "subdomain": "11bitstudios",
        "api_url": "https://11bitstudios.recruitee.com/api/offers/",
        "nlPriority": False,
        "discoveryMethod": "seed",
        "discoveryStage": "curated_seed",
        "careersUrl": "https://11bitstudios.recruitee.com/",
        "evidenceScore": 46,
        "evidenceTypes": ["web_provider_url", "seed_curated"],
        "evidenceSource": "url",
        "sourceDirectoryEntryUrl": "https://11bitstudios.recruitee.com/",
        "weakSignal": False,
        "id": BIT11_RECRUITEE_ID,
        "discoveredAt": "2026-12-18T12:00:00+00:00",
        "score": 48,
        "reasons": ["evidence_signal", "live_jobs_detected"],
        "sampleCount": 7,
        "jobsFound": 7,
        "confidence": "high",
        "lastProbedAt": "2026-12-18T12:00:00+00:00",
        "deferred": False,
        "candidateState": "live",
        "rankScore": 67,
        "rankReasons": [
            "high_confidence",
            "jobs_found_bonus",
            "evidence_rank_bonus",
            "structured_family",
            "existing_registry_match",
        ],
        "promotionLane": "manual_review",
        "approvedAt": "2026-12-18T12:00:00+00:00",
        "approvedBy": "registry_seed_sync",
        "liveAt": "2026-12-18T12:00:00+00:00",
        "quarantinedAt": "",
        "quarantineReason": "",
        "deferCount": 0,
        "firstDeferredAt": "",
        "lastDeferredAt": "",
        "registryState": "active",
        "pendingReason": "",
        "stateChangedAt": "2026-12-18T12:00:00+00:00",
        "stateChangedBy": "registry_seed_sync",
        "lastPromotedAt": "2026-12-18T12:00:00+00:00",
        "lastDemotedAt": "",
        "enabledByDefault": True,
        "promotionReason": "manual_review_only",
    },
)

RETIRED_ROWS: dict[str, dict[str, str]] = {
    "static:listing_url:https://www.riotgames.com/en/work-with-us": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://www.riotgames.com/en/work-with-us/jobs": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://www.riotgames.com/work-with-us": {
        "reason": "provider_cutover_covered_by_greenhouse",
        "coveredBySourceId": RIOT_GREENHOUSE_ID,
    },
    "static:listing_url:https://11bitstudios.com/jobs/": {
        "reason": "provider_cutover_covered_by_recruitee",
        "coveredBySourceId": BIT11_RECRUITEE_ID,
    },
    "static:listing_url:https://careers.11bitstudios.com": {
        "reason": "provider_cutover_covered_by_recruitee",
        "coveredBySourceId": BIT11_RECRUITEE_ID,
    },
}

ASTAGON_WWW_ID = "static:listing_url:https://www.astragon.com/company/vacancies"
ASTAGON_APEX_ID = "static:listing_url:https://astragon.com/company/vacancies"
CRITICAL_REFLEX_BAMBOOHR_ID = "bamboohr:listing_url:https://criticalreflex.bamboohr.com/careers"
CRITICAL_REFLEX_STATIC_ID = "static:listing_url:https://criticalreflex.com/jobs"
ASTAGON_WWW_ROW: dict[str, Any] = {
    "name": "astragon Development (Team17) (GameDevMap)",
    "studio": "astragon Development (Team17)",
    "company": "astragon Development (Team17)",
    "adapter": "static",
    "pages": ["https://www.astragon.com/company/vacancies"],
    "listing_url": "https://www.astragon.com/company/vacancies",
    "nlPriority": False,
    "discoveryMethod": "gamedevmap",
    "discoveryStage": "generic_static",
    "careersUrl": "https://www.astragon.com/company/vacancies",
    "evidenceSource": "gamedevmap",
    "evidenceTypes": [
        "gamedevmap_careers_url",
        "gamedevmap_directory",
        "gamedevmap_category",
        "gamedevmap_ai_reviewed",
        "gamedevmap_homepage_fetch",
    ],
    "evidenceScore": 40,
    "weakSignal": False,
    "enabledByDefault": True,
    "sourceDirectory": "gamedevmap",
    "sourceDirectoryUrl": "https://www.gamedevmap.com/index.php",
    "sourceDirectoryEntryUrl": (
        "https://www.gamedevmap.com/index.php?query=astragon+Development+"
        "%28Team17%29&exact=1&type=Developer+and+Publisher&country=Germany"
        "&state=North+Rhine-Westphalia&city=Dusseldorf"
    ),
    "sourceDirectoryCategories": ["Developer and Publisher"],
    "sourceDirectoryLocation": "Dusseldorf, North Rhine-Westphalia, Germany",
    "sourceDirectoryDuplicateCount": 1,
    "sourceDirectoryCity": "Dusseldorf",
    "sourceDirectoryState": "North Rhine-Westphalia",
    "sourceDirectoryCountry": "Germany",
    "sourceDirectoryAiResponse": "Correct (Manual Review)",
    "sourceDirectoryComments": "Verified as gaming site by Gemini.",
    "id": ASTAGON_WWW_ID,
    "score": 24,
    "reasons": ["evidence_signal", "live_jobs_detected"],
    "sampleCount": 4,
    "jobsFound": 4,
    "confidence": "medium",
    "discoveredAt": "2026-04-26T19:53:28.514169+00:00",
    "lastProbedAt": "2026-04-26T19:53:28.514169+00:00",
    "deferred": True,
    "candidateState": "live",
    "rankScore": 51,
    "rankReasons": ["medium_confidence", "jobs_found_bonus", "evidence_rank_bonus"],
    "promotionLane": "manual_review",
    "approvedAt": "2026-04-26T19:53:28.514169+00:00",
    "approvedBy": "registry_migration_v2",
    "liveAt": "2026-04-26T19:53:28.514169+00:00",
    "quarantinedAt": "",
    "quarantineReason": "",
    "deferCount": 1,
    "firstDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "lastDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "probeStatus": "ok",
    "probeDurationMs": 89,
    "prevalidatedDiscovery": True,
    "gamedevmapAuditValidated": True,
    "deferReason": "adapter_cap",
    "dropStage": "deferred_by_cap",
    "dropReason": "adapter_cap",
    "registryState": "active",
    "pendingReason": "",
    "stateChangedAt": "2026-04-26T20:23:21.870094+00:00",
    "stateChangedBy": "discovery_auto_approve",
    "lastPromotedAt": "2026-04-26T20:23:21.870094+00:00",
    "lastDemotedAt": "",
    "promotionReason": "cap_deferred_jobs_found",
}
CRITICAL_REFLEX_BAMBOOHR_ROW: dict[str, Any] = {
    "name": "Critical Reflex (BambooHR)",
    "studio": "Critical Reflex",
    "company": "Critical Reflex",
    "adapter": "bamboohr",
    "pages": ["https://criticalreflex.bamboohr.com/careers"],
    "listing_url": "https://criticalreflex.bamboohr.com/careers",
    "nlPriority": False,
    "discoveryMethod": "gamedevmap",
    "discoveryStage": "web_provider",
    "careersUrl": "https://criticalreflex.bamboohr.com/careers",
    "evidenceSource": "gamedevmap",
    "evidenceTypes": [
        "gamedevmap_careers_url",
        "gamedevmap_directory",
        "gamedevmap_category",
        "gamedevmap_ai_reviewed",
        "gamedevmap_homepage_fetch",
    ],
    "evidenceScore": 40,
    "weakSignal": False,
    "enabledByDefault": True,
    "sourceDirectory": "gamedevmap",
    "sourceDirectoryUrl": "https://www.gamedevmap.com/index.php",
    "sourceDirectoryEntryUrl": (
        "https://www.gamedevmap.com/index.php?query=Critical+Reflex&exact=1"
        "&type=Publisher&country=Cyprus&state=Nicosia&city=Nicosia"
    ),
    "sourceDirectoryCategories": ["Publisher"],
    "sourceDirectoryLocation": "Nicosia, Cyprus",
    "sourceDirectoryDuplicateCount": 1,
    "sourceDirectoryCity": "Nicosia",
    "sourceDirectoryState": "Nicosia",
    "sourceDirectoryCountry": "Cyprus",
    "sourceDirectoryAiResponse": "Correct (Gaming)",
    "sourceDirectoryComments": "Verified as gaming site by Gemini.",
    "id": CRITICAL_REFLEX_BAMBOOHR_ID,
    "score": 23,
    "reasons": ["evidence_signal", "live_jobs_detected"],
    "sampleCount": 3,
    "jobsFound": 3,
    "confidence": "medium",
    "discoveredAt": "2026-04-26T19:55:05.722898+00:00",
    "lastProbedAt": "2026-04-26T19:55:05.722898+00:00",
    "deferred": True,
    "candidateState": "live",
    "rankScore": 47,
    "rankReasons": ["medium_confidence", "jobs_found_bonus", "evidence_rank_bonus"],
    "promotionLane": "manual_review",
    "approvedAt": "2026-04-26T19:55:05.722898+00:00",
    "approvedBy": "registry_migration_v2",
    "liveAt": "2026-04-26T19:55:05.722898+00:00",
    "quarantinedAt": "",
    "quarantineReason": "",
    "deferCount": 1,
    "firstDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "lastDeferredAt": "2026-04-26T20:23:21.020522+00:00",
    "probeStatus": "ok",
    "probeDurationMs": 173,
    "prevalidatedDiscovery": True,
    "gamedevmapAuditValidated": True,
    "deferReason": "adapter_cap",
    "dropStage": "deferred_by_cap",
    "dropReason": "adapter_cap",
    "registryState": "active",
    "pendingReason": "",
    "stateChangedAt": "2026-04-26T20:23:21.870094+00:00",
    "stateChangedBy": "discovery_auto_approve",
    "lastPromotedAt": "2026-04-26T20:23:21.870094+00:00",
    "lastDemotedAt": "",
    "promotionReason": "cap_deferred_jobs_found",
}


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
