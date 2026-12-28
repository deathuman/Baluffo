"""Dedupe targeting on provable posting identity or body plus title/company."""

from __future__ import annotations

from typing import cast

from src import jobs_fetcher as jf
from src.jobs.common.dedup_evidence_bundle_report import build_dedup_evidence
from src.jobs.models import CanonicalJob

_LIVE_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000149558319"
_EXPIRED_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939"
_ALT_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000159414380"


def _sr_row(
    *,
    title: str,
    link: str,
    source_job_id: str,
    company: str = "People can Fly Studio",
    city: str = "Montréal",
    posted_at: str = "2026-09-15T10:02:22.685Z",
    extra_bundle: list[dict[str, object]] | None = None,
) -> CanonicalJob:
    entry: dict[str, object] = {
        "source": "smartrecruiters_sources",
        "sourceJobId": source_job_id,
        "jobLink": link,
        "postedAt": posted_at,
        "adapter": "smartrecruiters",
    }
    bundle = [entry, *(extra_bundle or [])]
    return CanonicalJob.from_mapping(
        {
            "title": title,
            "company": company,
            "city": city,
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": link,
            "sector": "Game",
            "profession": "technical-animator",
            "source": "smartrecruiters_sources",
            "sourceJobId": source_job_id,
            "postedAt": posted_at,
            "sourceBundle": bundle,
            "sourceBundleCount": len(bundle),
        }
    )


def _sr_bundle_entry(
    *, link: str, source_job_id: str, posted_at: str = "2026-09-15T10:02:22.685Z"
) -> dict[str, object]:
    return {
        "source": "smartrecruiters_sources",
        "sourceJobId": source_job_id,
        "jobLink": link,
        "postedAt": posted_at,
        "adapter": "smartrecruiters",
    }


def _canonical_sr(
    *,
    title: str,
    link: str,
    source_job_id: str,
    active: bool,
    body_hash: str = "",
    uuid: str = "",
    city: str = "Montréal",
    company: str = "People can Fly Studio",
) -> CanonicalJob:
    raw = {
        "title": title,
        "company": company,
        "city": city,
        "country": "CA",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": link,
        "sector": "Game",
        "profession": "technical-animator",
        "sourceJobId": source_job_id,
        "postedAt": "2026-09-15T10:02:22.685Z",
        "active": active,
    }
    if body_hash:
        raw["bodyHash"] = body_hash
    if uuid:
        raw["uuid"] = uuid
    row = jf.canonicalize_job(
        raw,
        source="smartrecruiters_sources",
        fetched_at=jf.now_iso(),
    )
    assert row is not None
    return cast(CanonicalJob, row)


def test_shared_provider_posting_identity_merges_surviving_duplicate_rows() -> None:
    bilingual = "Animateur technique senior / Senior Technical Animator"
    row_1998 = _sr_row(
        title=bilingual,
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        extra_bundle=[
            _sr_bundle_entry(
                link=_LIVE_LINK, source_job_id="smartrecruiters:PeopleCanFly:744000149558319"
            )
        ],
    )
    row_3583 = _sr_row(
        title=bilingual,
        link=_ALT_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000159414380",
        extra_bundle=[
            _sr_bundle_entry(
                link=_LIVE_LINK, source_job_id="smartrecruiters:PeopleCanFly:744000149558319"
            )
        ],
    )

    rows, stats = jf.deduplicate_jobs([row_1998, row_3583])
    gate = build_dedup_evidence(stats, rows)["dedupAuditGate"]

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSamePostingIdentity"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_findgamejobs_copy_merges_with_smartrecruiters_row_by_posting_identity() -> None:
    bilingual = "Animateur technique senior / Senior Technical Animator"
    row_1998 = _sr_row(
        title=bilingual,
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        extra_bundle=[
            _sr_bundle_entry(
                link=_LIVE_LINK, source_job_id="smartrecruiters:PeopleCanFly:744000149558319"
            )
        ],
    )
    row_3583 = _sr_row(
        title=bilingual,
        link=_ALT_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000159414380",
        extra_bundle=[
            _sr_bundle_entry(
                link=_LIVE_LINK, source_job_id="smartrecruiters:PeopleCanFly:744000149558319"
            )
        ],
    )
    row_7070 = CanonicalJob.from_mapping(
        {
            "title": "Senior Technical Animator",
            "company": "OyunStüdyosu",
            "city": "Istanbul",
            "country": "TR",
            "jobLink": "https://findgamejobs.com/job/smartrecruiters-people-can-fly-744000149558319",
            "source": "static_source_findgamejobs",
            "sourceJobId": "findgamejobs:744000149558319",
            "sourceBundle": [
                {
                    "source": "static_source_findgamejobs",
                    "sourceJobId": "findgamejobs:744000149558319",
                    "jobLink": "https://findgamejobs.com/job/smartrecruiters-people-can-fly-744000149558319",
                },
                {
                    "source": "static_source_findgamejobs",
                    "sourceJobId": "findgamejobs:744000149558319",
                    "jobLink": _LIVE_LINK,
                },
            ],
            "sourceBundleCount": 2,
        }
    )
    row_7071 = CanonicalJob.from_mapping(
        {
            "title": "Technical Animator",
            "company": "People Can Fly",
            "city": "Warsaw",
            "country": "PL",
            "jobLink": "https://www.gracklehq.com/jobs/other-123",
            "source": "static_source_gracklehq",
            "sourceJobId": "gracklehq:other-123",
        }
    )

    rows, stats = jf.deduplicate_jobs([row_1998, row_3583, row_7070, row_7071])
    gate = build_dedup_evidence(stats, rows)["dedupAuditGate"]

    assert stats["mergedCount"] == 2
    assert len(rows) == 2
    assert any("gracklehq" in row.jobLink for row in rows)
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSamePostingIdentity"] == 2
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_same_uuid_expired_postings_merge_by_posting_identity() -> None:
    posting_uuid = "97dadc9e-c3c1-4d7e-8d1b-3a6f6f7e8a90"
    row_939 = _canonical_sr(
        title="Animateur technique senior / Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        active=False,
        uuid=posting_uuid,
    )
    row_380 = _canonical_sr(
        title="Animateur technique senior / Senior Technical Animator",
        link=_ALT_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000159414380",
        active=False,
        uuid=posting_uuid,
    )

    rows, stats = jf.deduplicate_jobs([row_939, row_380])
    gate = build_dedup_evidence(stats, rows)["dedupAuditGate"]

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSamePostingIdentity"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_same_body_same_title_company_different_posting_ids_merges() -> None:
    expired = _canonical_sr(
        title="Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        active=False,
        body_hash="6425857643b0",
        city="Montréal",
    )
    live = _canonical_sr(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
        active=True,
        body_hash="6425857643b0",
        city="Toronto",
    )

    rows, stats = jf.deduplicate_jobs([expired, live])
    gate = build_dedup_evidence(stats, rows)["dedupAuditGate"]

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert rows[0].jobLink == _LIVE_LINK
    assert gate["currentRunNonPrimaryMergeCounts"]["blocking"] == 0
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSameBodyDuplicate"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_title_and_company_alone_does_not_merge() -> None:
    first = _sr_row(
        title="Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        city="Montréal",
    )
    second = _sr_row(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
        city="Toronto",
    )

    rows, stats = jf.deduplicate_jobs([first, second])

    assert stats["mergedCount"] == 0
    assert len(rows) == 2


def test_greenhouse_same_posting_identity_merges_different_locations() -> None:
    first = jf.canonicalize_job(
        {
            "title": "Gameplay Engineer",
            "company": "Studio X",
            "city": "Montréal",
            "country": "CA",
            "jobLink": "https://example.com/jobs/123456",
            "sourceJobId": "greenhouse:studiox:123456",
        },
        source="greenhouse_boards",
        fetched_at="2026-03-20T00:00:00Z",
    )
    second = jf.canonicalize_job(
        {
            "title": "Gameplay Engineer",
            "company": "Studio X",
            "city": "Toronto",
            "country": "CA",
            "jobLink": "https://example.org/careers/123456",
            "sourceJobId": "greenhouse:studiox:123456",
        },
        source="greenhouse_boards",
        fetched_at="2026-03-20T00:00:00Z",
    )
    assert first is not None and second is not None

    rows, stats = jf.deduplicate_jobs([first, second])
    gate = build_dedup_evidence(stats, rows)["dedupAuditGate"]

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert gate["currentRunMergeGateTierCounts"]["monitorSmartrecruitersSamePostingIdentity"] == 1
    assert "current_run_non_primary_merges_need_review" not in gate["blockers"]


def test_google_sheets_category_label_does_not_merge_provider_by_identity() -> None:
    gs = jf.canonicalize_job(
        {
            "title": "Animator",
            "company": "Unknown company",
            "city": "Remote",
            "country": "Unknown",
            "locations": [{"city": "Remote", "country": "Unknown"}],
            "jobLink": "https://job-boards.greenhouse.io/scopely/jobs/8490814002",
            "sector": "Game",
            "sourceJobId": "sheet-5000",
        },
        source="google_sheets",
        fetched_at="2026-03-20T00:00:00Z",
    )
    provider = jf.canonicalize_job(
        {
            "title": "Senior Product Manager Economy Monopoly GO",
            "company": "Scopely",
            "city": "Culver City",
            "country": "United States",
            "locations": [{"city": "Culver City", "country": "United States"}],
            "jobLink": "https://job-boards.eu.greenhouse.io/scopely/jobs/8490814002",
            "sector": "Game",
            "sourceJobId": "greenhouse:scopely:8490814002",
        },
        source="greenhouse_boards",
        fetched_at="2026-03-20T00:00:00Z",
    )
    assert gs is not None and provider is not None

    rows, stats = jf.deduplicate_jobs([provider, gs])

    assert stats["outputCount"] == 2
    assert len(rows) == 2


def test_title_and_company_with_same_location_alone_still_blocks_distinct_provider_ids() -> None:
    first = _sr_row(
        title="Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
    )
    second = _sr_row(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
    )

    rows, stats = jf.deduplicate_jobs([first, second])

    assert stats["mergedCount"] == 0
    assert len(rows) == 2
