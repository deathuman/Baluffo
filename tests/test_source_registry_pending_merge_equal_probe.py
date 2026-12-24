from __future__ import annotations

from src.source_registry_pending_merge import merge_run_pending_rows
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


def test_equal_timestamp_positive_probe_stamps_discovery_evidence() -> None:
    run = {**_CURRENT, "candidateState": "validated", "lastProbeStatus": "ok"}
    merged, _restaged, updated = merge_run_pending_rows([dict(_CURRENT)], [run])
    assert updated == 1
    assert merged[0]["probeEvidenceSource"] == REGISTRY_EVIDENCE_SOURCE_DISCOVERY_PROBE
    assert merged[0]["reprobeEvidenceAt"] == _PROBED_AT


def test_equal_timestamp_failed_probe_does_not_stamp_discovery_evidence() -> None:
    run = {
        **_CURRENT,
        "candidateState": "validated",
        "lastProbeStatus": "error",
        "lastProbeError": "fetch timed out",
    }
    merged, _restaged, _updated = merge_run_pending_rows([dict(_CURRENT)], [run])
    assert "probeEvidenceSource" not in merged[0]
