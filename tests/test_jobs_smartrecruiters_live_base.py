"""Dedupe must keep a live SmartRecruiters posting as the base record."""

from __future__ import annotations

from src import jobs_fetcher as jf
from src.jobs.common.smartrecruiters_identity import smartrecruiters_posting_identity_keys
from src.jobs.dedup_identity import choose_base_record, prefer_live_primary_row
from src.jobs.models import CanonicalJob

_LIVE_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000149558319"
_EXPIRED_LINK = "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939"


def _row(
    *,
    title: str,
    link: str,
    source_job_id: str,
    posted_at: str,
    active: bool | None,
    extra_bundle: list[dict[str, object]] | None = None,
) -> CanonicalJob:
    entry: dict[str, object] = {
        "source": "smartrecruiters_sources",
        "sourceJobId": source_job_id,
        "jobLink": link,
        "postedAt": posted_at,
        "adapter": "smartrecruiters",
    }
    if active is not None:
        entry["active"] = active
    bundle = [entry, *(extra_bundle or [])]
    return CanonicalJob.from_mapping(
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
            "source": "smartrecruiters_sources",
            "sourceJobId": source_job_id,
            "postedAt": posted_at,
            "sourceBundle": bundle,
            "sourceBundleCount": len(bundle),
        }
    )


def test_choose_base_record_prefers_live_posting_over_newer_expired_repost() -> None:
    expired = _row(
        title="Animateur technique senior / Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        posted_at="2026-12-22T15:55:46.513Z",
        active=False,
    )
    live = _row(
        title="Senior Technical Animator",
        link=_LIVE_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000149558319",
        posted_at="2026-09-15T10:02:22.685Z",
        active=True,
    )

    base, other = choose_base_record(expired, live)

    assert base.jobLink == _LIVE_LINK
    assert other.jobLink == _EXPIRED_LINK


def test_findgamejobs_url_extracts_the_full_smartrecruiters_posting_id() -> None:
    keys = smartrecruiters_posting_identity_keys(
        {"jobLink": ("https://findgamejobs.com/job/smartrecruiters-people-can-fly-744000149558319")}
    )

    assert "smartrecruiters:744000149558319" in keys


def test_prefer_live_primary_row_promotes_live_bundle_posting() -> None:
    row = _row(
        title="Senior Technical Animator",
        link=_EXPIRED_LINK,
        source_job_id="smartrecruiters:PeopleCanFly:744000168566939",
        posted_at="2026-12-22T15:55:46.513Z",
        active=False,
        extra_bundle=[
            {
                "source": "smartrecruiters_sources",
                "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
                "jobLink": _LIVE_LINK,
                "postedAt": "2026-09-15T10:02:22.685Z",
                "adapter": "smartrecruiters",
                "active": True,
            }
        ],
    )

    promoted = prefer_live_primary_row(row)

    assert promoted.jobLink == _LIVE_LINK
    assert promoted.sourceJobId == "smartrecruiters:PeopleCanFly:744000149558319"
    assert promoted.postedAt == "2026-09-15T10:02:22.685Z"


def test_deduplicate_alias_merge_keeps_live_link_and_live_date() -> None:
    now_iso = jf.now_iso()
    expired = jf.canonicalize_job(
        {
            "title": "Animateur technique senior / Senior Technical Animator",
            "company": "People can Fly Studio",
            "city": "Montréal",
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": _EXPIRED_LINK,
            "sector": "Game",
            "profession": "technical-animator",
            "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
            "postedAt": "2026-12-22T15:55:46.513Z",
            "active": False,
        },
        source="smartrecruiters_sources",
        fetched_at=now_iso,
    )
    live = jf.canonicalize_job(
        {
            "title": "Senior Technical Animator",
            "company": "People can Fly Studio",
            "city": "Montréal",
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": _LIVE_LINK,
            "sector": "Game",
            "profession": "technical-animator",
            "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
            "postedAt": "2026-09-15T10:02:22.685Z",
            "active": True,
        },
        source="smartrecruiters_sources",
        fetched_at=now_iso,
    )
    assert expired is not None and live is not None

    rows, stats = jf.deduplicate_jobs([expired, live])

    assert stats["mergedCount"] == 1
    assert len(rows) == 1
    assert rows[0].jobLink == _LIVE_LINK
    assert rows[0].postedAt.startswith("2026-09-15T10:02:22.685")


def test_live_posting_beats_unknown_newer_posting_and_keeps_live_date() -> None:
    now_iso = jf.now_iso()
    unknown = jf.canonicalize_job(
        {
            "title": "Animateur technique senior / Senior Technical Animator",
            "company": "People can Fly Studio",
            "city": "Montréal",
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": _EXPIRED_LINK,
            "sector": "Game",
            "profession": "technical-animator",
            "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
            "postedAt": "2026-12-22T15:55:46.513Z",
        },
        source="smartrecruiters_sources",
        fetched_at=now_iso,
    )
    live = jf.canonicalize_job(
        {
            "title": "Senior Technical Animator",
            "company": "People can Fly Studio",
            "city": "Montréal",
            "country": "CA",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": _LIVE_LINK,
            "sector": "Game",
            "profession": "technical-animator",
            "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
            "postedAt": "2026-09-15T10:02:22.685Z",
            "active": True,
        },
        source="smartrecruiters_sources",
        fetched_at=now_iso,
    )
    assert unknown is not None and live is not None

    rows, stats = jf.deduplicate_jobs([unknown, live])

    assert stats["mergedCount"] == 1
    assert rows[0].jobLink == _LIVE_LINK
    assert rows[0].postedAt.startswith("2026-09-15T10:02:22.685")
