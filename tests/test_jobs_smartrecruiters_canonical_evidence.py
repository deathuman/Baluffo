"""SmartRecruiters posting evidence carried into canonical rows and bundles."""

from __future__ import annotations

from src.jobs.canonicalize_locations import canonicalize_job
from src.jobs.dedup_state import _merge_source_bundle
from src.jobs.pipeline_run_setup import canonicalize_existing_output_row


def _raw_row(**extra: object) -> dict[str, object]:
    return {
        "title": "Senior Technical Animator",
        "company": "People Can Fly Studio",
        "city": "Montréal",
        "country": "CA",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939",
        "sector": "Game",
        "profession": "technical-animator",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "postedAt": "2026-12-22T15:55:46.513Z",
        **extra,
    }


def test_canonical_job_carries_smartrecruiters_evidence_in_source_bundle() -> None:
    row = canonicalize_job(
        _raw_row(
            active=False,
            uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
            bodyHash="abc123",
        ),
        source="smartrecruiters_sources",
        fetched_at="2026-12-24T10:00:00Z",
    )

    assert row is not None
    entry = row.sourceBundle[0]
    assert entry["active"] is False
    assert entry["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert entry["bodyHash"] == "abc123"


def test_canonicalize_existing_output_row_drops_stale_active_evidence() -> None:
    row = canonicalize_job(
        _raw_row(
            active=True,
            uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
            bodyHash="abc123",
        ),
        source="smartrecruiters_sources",
        fetched_at="2026-12-24T10:00:00Z",
    )
    assert row is not None
    existing = row.to_dict()
    existing["sourceBundleCount"] = 1

    seeded = canonicalize_existing_output_row(
        existing,
        source="smartrecruiters_sources",
        fetched_at="2026-12-24T10:05:00Z",
    )

    assert seeded is not None
    entry = seeded.sourceBundle[0]
    assert "active" not in entry
    assert entry["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert entry["bodyHash"] == "abc123"


def test_canonicalize_existing_output_row_keeps_other_provider_active_flags() -> None:
    row = {
        "title": "Senior Technical Animator",
        "company": "People Can Fly Studio",
        "city": "Montréal",
        "country": "CA",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": "https://example.com/jobs/1",
        "sector": "Game",
        "profession": "technical-animator",
        "source": "other_provider",
        "sourceJobId": "other:1",
        "sourceBundle": [
            {
                "source": "other_provider",
                "sourceJobId": "other:1",
                "jobLink": "https://example.com/jobs/1",
                "adapter": "other",
                "active": True,
            }
        ],
        "sourceBundleCount": 1,
    }

    seeded = canonicalize_existing_output_row(
        row,
        source="other_provider",
        fetched_at="2026-12-24T10:05:00Z",
    )

    assert seeded is not None
    assert seeded.sourceBundle[0]["active"] is True


def test_merge_source_bundle_enriches_same_key_with_fresh_evidence() -> None:
    existing = {
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "jobLink": "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939",
        "adapter": "smartrecruiters",
    }
    incoming = {
        **existing,
        "active": False,
        "uuid": "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
        "bodyHash": "abc123",
    }

    merged = _merge_source_bundle([{"sourceBundle": [existing]}, {"sourceBundle": [incoming]}])

    assert len(merged) == 1
    assert merged[0]["active"] is False
    assert merged[0]["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert merged[0]["bodyHash"] == "abc123"
