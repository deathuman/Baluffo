"""SmartRecruiters same-body duplicate gate handling."""

from __future__ import annotations

from src import jobs_fetcher as jf
from src.jobs.common.dedup_evidence_bundle_report import build_dedup_evidence
from src.jobs.dedup_gate import _merge_gate_tier
from src.jobs.models import CanonicalJob

_LIVE_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000149558319"
_EXPIRED_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939"


def _canonical_row(
    *,
    title: str,
    link: str,
    source_job_id: str,
    posted_at: str,
    active: bool,
    body_hash: str = "6425857643b0",
):
    row = jf.canonicalize_job(
        {
            "title": title,
            "company": "People can Fly Studio",
            "city": "Montréal",
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": link,
            "sector": "Game",
            "profession": "technical-animator",
            "sourceJobId": source_job_id,
            "postedAt": posted_at,
            "active": active,
            "bodyHash": body_hash,
        },
        source="smartrecruiters_sources",
        fetched_at=jf.now_iso(),
    )
    assert row is not None
    return row


def test_same_body_dead_repost_and_live_posting_merge_without_audit_blocker() -> None:
    expired = _canonical_row(
        title="Animateur technique senior / Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        posted_at="2026-12-22T15:55:46.513Z",
        active=False,
    )
    live = _canonical_row(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
        posted_at="2026-09-15T10:02:22.685Z",
        active=True,
    )

    rows, stats = jf.deduplicate_jobs([expired, live])
    evidence = build_dedup_evidence(stats, rows)
    gate = evidence["dedupAuditGate"]

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert rows[0].jobLink == _LIVE_LINK
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunNonPrimaryMergeCounts"]["monitor"] == 1
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSameBodyDuplicate"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]
    assert gate["status"] != "blocked"
    sample = evidence["currentRunMergeExamples"][0]
    assert sample["mergeReason"] == "secondary_key"
    assert sample["blocksLifecycle"] is False
    assert sample["nonBlockingReason"] == "smartrecruiters_same_body_duplicate"


def test_title_location_alias_without_body_hash_is_monitor_not_blocking() -> None:
    expired = _canonical_row(
        title="Animateur technique senior / Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        posted_at="2026-12-22T15:55:46.513Z",
        active=False,
        body_hash="",
    )
    live = _canonical_row(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
        posted_at="2026-09-15T10:02:22.685Z",
        active=True,
        body_hash="",
    )

    rows, stats = jf.deduplicate_jobs([expired, live])
    evidence = build_dedup_evidence(stats, rows)
    gate = evidence["dedupAuditGate"]

    assert rows[0].jobLink == _LIVE_LINK
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersTitleLocationAlias"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_sparse_identity_same_body_pair_is_monitor() -> None:
    existing = {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "jobLink": _EXPIRED_LINK,
        "sourceBundle": [
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
                "jobLink": _EXPIRED_LINK,
                "adapter": "smartrecruiters",
                "bodyHash": "6425857643b0",
            }
        ],
    }
    incoming = {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
        "jobLink": _LIVE_LINK,
        "sourceBundle": [
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
                "jobLink": _LIVE_LINK,
                "adapter": "smartrecruiters",
                "bodyHash": "6425857643b0",
            }
        ],
    }

    tier, reason = _merge_gate_tier(
        merge_reason="sparse_identity",
        existing=CanonicalJob.from_mapping(existing),
        payload=incoming,
    )

    assert tier == "monitor"
    assert reason == "smartrecruiters_same_body_duplicate"


def test_non_smartrecruiters_same_body_pair_stays_blocking() -> None:
    bundle_entry = {
        "source": "greenhouse_boards",
        "sourceJobId": "greenhouse:studio:1",
        "jobLink": "https://boards.greenhouse.io/studio/jobs/1",
        "adapter": "greenhouse",
        "bodyHash": "6425857643b0",
    }
    existing = {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "source": "greenhouse_boards",
        "sourceJobId": "greenhouse:studio:1",
        "jobLink": "https://boards.greenhouse.io/studio/jobs/1",
        "sourceBundle": [bundle_entry],
    }
    incoming = {
        **existing,
        "sourceJobId": "greenhouse:studio:2",
        "jobLink": "https://boards.greenhouse.io/studio/jobs/2",
        "sourceBundle": [
            {
                **bundle_entry,
                "sourceJobId": "greenhouse:studio:2",
                "jobLink": "https://boards.greenhouse.io/studio/jobs/2",
            }
        ],
    }

    tier, reason = _merge_gate_tier(
        merge_reason="secondary_key",
        existing=CanonicalJob.from_mapping(existing),
        payload=incoming,
    )

    assert tier == "blocking"
    assert reason == "trusted_identity"


def test_same_body_without_title_or_company_proof_stays_blocking() -> None:
    existing = {
        "title": "Senior Technical Animator",
        "company": "People can Fly Studio",
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "jobLink": _EXPIRED_LINK,
        "sourceBundle": [
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
                "jobLink": _EXPIRED_LINK,
                "adapter": "smartrecruiters",
                "bodyHash": "6425857643b0",
            }
        ],
    }
    incoming = {
        "title": "Different Role",
        "company": "Different Studio",
        "source": "smartrecruiters_sources",
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
        "jobLink": _LIVE_LINK,
        "sourceBundle": [
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
                "jobLink": _LIVE_LINK,
                "adapter": "smartrecruiters",
                "bodyHash": "6425857643b0",
            }
        ],
    }
    existing_row = CanonicalJob.from_mapping(existing)

    tier, reason = _merge_gate_tier(
        merge_reason="secondary_key",
        existing=existing_row,
        payload=incoming,
    )

    assert tier == "blocking"
    assert reason == "trusted_identity"
