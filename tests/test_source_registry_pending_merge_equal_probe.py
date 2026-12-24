from __future__ import annotations

from src.source_registry_identity import unique_sources
from src.source_registry_pending_merge import mark_run_probe_evidence, merge_run_pending_rows
from src.source_registry_state import REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE

_PROBED_AT = "2026-12-23T00:04:21.647902+00:00"
_CURRENT = {
    "id": "static:listing_url:https://studio.example/jobs",
    "adapter": "static",
    "name": "Studio",
    "listing_url": "https://studio.example/jobs",
    "registryState": "pending",
    "candidateState": "hidden",
    "pendingReason": "fetch_failure_retire",
    "jobsFound": 5,
    "sampleCount": 5,
    "weakSignal": False,
    "lastProbedAt": _PROBED_AT,
}


def test_equal_timestamp_marked_run_row_carries_probe_evidence() -> None:
    run = mark_run_probe_evidence(
        {**_CURRENT, "candidateState": "validated", "lastProbeStatus": "ok"}
    )
    assert run["probeEvidenceSource"] == REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE
    merged, _restaged, updated = merge_run_pending_rows([dict(_CURRENT)], [run])
    assert updated == 1
    assert merged[0]["probeEvidenceSource"] == REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE
    assert merged[0]["reprobeEvidenceAt"] == _PROBED_AT


def test_equal_timestamp_unmarked_snapshot_does_not_stamp_evidence() -> None:
    run = {**_CURRENT, "candidateState": "validated", "lastProbeStatus": "ok"}
    merged, _restaged, _updated = merge_run_pending_rows([dict(_CURRENT)], [run])
    assert "probeEvidenceSource" not in merged[0]


def test_equal_timestamp_failed_marked_row_does_not_stamp_evidence() -> None:
    run = {
        **_CURRENT,
        "lastProbeStatus": "error",
        "lastProbeError": "fetch timed out",
        "probeEvidenceSource": REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE,
    }
    merged, _restaged, _updated = merge_run_pending_rows([dict(_CURRENT)], [run])
    assert "probeEvidenceSource" not in merged[0]


def test_production_staged_snapshot_stamps_only_the_queued_probed_row() -> None:
    queued = mark_run_probe_evidence(
        {
            **{
                key: value
                for key, value in _CURRENT.items()
                if key not in {"probeEvidenceSource", "reprobeEvidenceAt"}
            },
            "id": "static:listing_url:https://queued.example/jobs",
            "listing_url": "https://queued.example/jobs",
            "lastProbedAt": "2026-12-23T00:05:00+00:00",
        }
    )
    current_queued = {**queued, "lastProbedAt": "2026-12-22T00:00:00+00:00"}
    unprobed = {
        **_CURRENT,
        "id": "static:listing_url:https://unprobed.example/jobs",
        "listing_url": "https://unprobed.example/jobs",
        "lastProbedAt": _PROBED_AT,
    }
    staged = unique_sources([dict(queued), dict(unprobed)])
    merged, _restaged, _updated = merge_run_pending_rows(
        [dict(current_queued), dict(unprobed)], staged
    )
    by_id = {row["id"]: row for row in merged}
    assert by_id[queued["id"]]["probeEvidenceSource"] == REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE
    assert "probeEvidenceSource" not in by_id[unprobed["id"]]
