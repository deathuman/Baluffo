from __future__ import annotations

from typing import Any

from src.jobs.common.non_job_rows import (
    is_ats_hostname_company,
    is_non_job_provider_row,
    repair_hostname_company,
)
from src.jobs.dedup import CanonicalDeduplicator
from src.jobs.dedup_identity import _company_display_quality, company_preference_score
from src.jobs.finalize_row_sanitize import sanitize_finalize_rows_with_stats
from src.jobs.models import CanonicalJob
from src.jobs.page_gating import looks_like_source_specific_static_noise_row
from src.jobs.state_lifecycle_orchestration import apply_job_lifecycle_state
from src.jobs.state_lifecycle_transitions import _apply_non_job_lifecycle_entry


def _row(**overrides: Any) -> CanonicalJob:
    payload: dict[str, Any] = {
        "title": "Senior Unity Technical Artist",
        "company": "gamepoint.bamboohr.com",
        "jobLink": "https://gamepoint.bamboohr.com/careers/262",
        "source": "bamboohr_sources",
        "sourceJobId": "bamboohr:262",
        "sector": "Game",
    }
    payload.update(overrides)
    return CanonicalJob.from_mapping(payload)


def test_bamboohr_marketing_rows_are_non_job_and_real_jobs_are_kept() -> None:
    assert is_non_job_provider_row(
        {
            "title": "AI Principles",
            "jobLink": "https://rockbitegames.bamboohr.com/platform/recruiting-software",
        }
    )
    assert is_non_job_provider_row(
        {"title": "API", "jobLink": "https://rockbitegames.bamboohr.com/careers/list"}
    )
    assert is_non_job_provider_row({"title": "Log In", "jobLink": "https://app.bamboohr.com/login"})
    assert is_non_job_provider_row(
        {"title": "Sales", "jobLink": "https://www.bamboohr.com/careers/sales"}
    )
    assert is_non_job_provider_row(
        {"title": "Support", "jobLink": "https://bamboohr.com/careers/support"}
    )
    assert not is_non_job_provider_row(
        {
            "title": "Senior Unity Technical Artist",
            "jobLink": "https://gamepoint.bamboohr.com/careers/262",
        }
    )
    assert not is_non_job_provider_row(
        {
            "title": "Gameplay Programmer",
            "jobLink": "https://beamdog.bamboohr.com/jobs/view/gameplay-programmer",
        }
    )
    assert not is_non_job_provider_row(
        {
            "title": "Technical Animator",
            "jobLink": "https://redbarrels.bamboohr.com/jobs/view.php?id=49",
        }
    )


def test_gamejobs_navigation_and_tagline_rows_are_non_job() -> None:
    for title, link in (
        ("Post a job for free", "https://gamejobs.work/jobs/new"),
        ("Game Artist Jobs", "https://gamejobs.work/"),
        ("3D Artist", "https://gamejobs.work/jobs/3d-artist-414787d0/apply"),
        (
            "An Indie GameDev Collective, based in Italy. Makers of W********",
            "https://gamejobs.work/jobs/3d-artist-414787d0",
        ),
        (
            "German Game Dev Studio",
            "https://gamejobs.work/jobs/3d-character-artist-internship-dbf69bd3",
        ),
        ("Mobile Games Studio", "https://gamejobs.work/jobs/character-artist-4d2ecbe1"),
        ("3D Artist Milan Based Studio", "https://gamejobs.work/jobs/3d-artist-4be0f072"),
    ):
        assert is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    assert not is_non_job_provider_row(
        {"title": "3D Artist", "jobLink": "https://gamejobs.work/jobs/3d-artist-414787d0"}
    )
    assert not is_non_job_provider_row(
        {
            "title": "Stage_Character Artist H/F",
            "jobLink": "https://gamejobs.work/jobs/stage_character-artist-h-f-44444444",
        }
    )
    assert not is_non_job_provider_row(
        {
            "title": "Senior Game 3D Artist (6 month FTC)",
            "jobLink": "https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5",
        }
    )


def test_hostname_company_repair_keeps_real_domain_companies() -> None:
    assert is_ats_hostname_company("gamepoint.bamboohr.com")
    assert is_ats_hostname_company("gamedistrict.applytojob.com")
    assert is_ats_hostname_company("playdead.breezy.hr")
    assert not is_ats_hostname_company("Navina.ai")
    assert not is_ats_hostname_company("MY.GAMES")
    assert (
        repair_hostname_company(
            "gamepoint.bamboohr.com", "https://gamepoint.bamboohr.com/careers/262"
        )
        == "Gamepoint"
    )
    assert (
        repair_hostname_company(
            "gamedistrict.applytojob.com",
            "https://gamedistrict.applytojob.com/apply/abc/Artist",
        )
        == "Gamedistrict"
    )
    assert (
        repair_hostname_company("playdead.breezy.hr", "https://playdead.breezy.hr/p/123-artist")
        == "Playdead"
    )
    assert repair_hostname_company("Navina.ai", "https://careers.navina.ai/jobs/1") == "Navina.ai"


def test_sanitize_finalize_rows_drops_bad_seeded_rows_and_repairs_companies() -> None:
    rows = [
        _row(
            title="AI Principles",
            company="rockbitegames.bamboohr.com",
            jobLink="https://rockbitegames.bamboohr.com/platform/recruiting-software",
        ),
        _row(
            title="Senior Unity Technical Artist",
            company="gamepoint.bamboohr.com",
            jobLink="https://gamepoint.bamboohr.com/careers/262",
        ),
        _row(
            title="Post a job for free",
            company="Game Jobs",
            jobLink="https://gamejobs.work/jobs/new",
        ),
        _row(
            title="An Indie GameDev Collective, based in Italy. Makers of W********",
            company="Game Jobs",
            jobLink="https://gamejobs.work/jobs/3d-artist-414787d0",
        ),
        _row(
            title="3D Artist",
            company="An Indie GameDev Collective, based in Italy. Makers of W********",
            jobLink="https://gamejobs.work/jobs/3d-artist-414787d0",
        ),
        _row(
            title="UX/UI designer",
            company="Navina.ai",
            jobLink="https://careers.navina.ai/jobs/1",
        ),
    ]
    sanitized, observed, _ = sanitize_finalize_rows_with_stats(rows)
    assert observed is None
    assert [row.jobLink for row in sanitized] == [
        "https://gamepoint.bamboohr.com/careers/262",
        "https://gamejobs.work/jobs/3d-artist-414787d0",
        "https://careers.navina.ai/jobs/1",
    ]
    assert sanitized[0].company == "Gamepoint"
    assert sanitized[1].company == "Unknown"
    assert sanitized[2].company == "Navina.ai"


def test_sanitize_finalize_rows_drops_seeded_gamejobs_when_fresh_rows_observed() -> None:
    seeded = _row(
        title="Senior Game 3D Artist (6 month FTC) LEGO Digital Play",
        company="Game Jobs",
        jobLink="https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5",
        availabilityId="availability-gamejobs-seeded",
    )
    observed = _row(
        title="Senior Game 3D Artist (6 month FTC)",
        company="LEGO Digital Play",
        jobLink="https://gamejobs.work/jobs/senior-game-3d-artist-6-month-ftc-594323c5",
    )
    canonical, observed_clean, _ = sanitize_finalize_rows_with_stats(
        [seeded, observed], observed_rows=[observed]
    )
    assert observed_clean == [observed]
    assert canonical == [observed]
    kept, _, _ = sanitize_finalize_rows_with_stats([seeded], observed_rows=[])
    assert [row.jobLink for row in kept] == [seeded.jobLink]
    assert kept[0].company == "Unknown"


def test_dedup_merge_prefers_real_company_over_hostname() -> None:
    seeded = _row(
        company="gamepoint.bamboohr.com",
        availabilityId="availability-gamepoint-262",
        firstSeenAt="2026-12-09T22:22:12+00:00",
    )
    fetched = _row(
        company="GamePoint",
        city="Krakow",
        country="Poland",
        workType="Remote",
        contractType="Full-Time",
        locationSummary="Krakow, Malopolskie, Poland",
    )
    assert company_preference_score(seeded) < company_preference_score(fetched)
    assert _company_display_quality("GamePoint") > _company_display_quality("Gamepoint")
    deduped = CanonicalDeduplicator().process([seeded, fetched])
    assert len(deduped) == 1
    assert deduped[0].company == "GamePoint"
    assert deduped[0].city == "Krakow"
    assert deduped[0].workType == "Remote"


def test_non_job_lifecycle_entry_drains_marketing_row() -> None:
    entry: dict[str, Any] = {
        "status": "active",
        "title": "AI Principles",
        "company": "rockbitegames.bamboohr.com",
        "jobLink": "https://rockbitegames.bamboohr.com/platform/recruiting-software",
        "source": "bamboohr_sources",
        "sourceJobId": "bamboohr:abc",
        "availabilityId": "availability-rockbite-1",
        "availabilityStatus": "available",
    }
    drained = _apply_non_job_lifecycle_entry(entry, finished_at="2026-12-17T12:00:00+00:00")
    assert drained is not None
    assert drained["status"] == "likely_removed"
    assert drained["availabilityStatus"] == "unavailable"
    assert drained["availabilityEvidence"]["kind"] == "non_job_provenance"
    assert drained["availabilityClosureOrigin"] == "non_job_provenance"
    assert _apply_non_job_lifecycle_entry(entry, finished_at="2026-12-17T12:00:00+00:00") is None


def test_failed_source_non_job_row_drains_in_lifecycle() -> None:
    entry: dict[str, Any] = {
        "status": "active",
        "firstSeenAt": "2026-12-16T23:28:40+00:00",
        "lastSeenAt": "2026-12-17T00:28:51+00:00",
        "title": "AI Principles",
        "company": "rockbitegames.bamboohr.com",
        "jobLink": "https://rockbitegames.bamboohr.com/platform/recruiting-software",
        "source": "bamboohr_sources",
        "sourceJobId": "bamboohr:abc",
        "availabilityId": "availability-rockbite-1",
        "availabilityStatus": "available",
    }
    rows, lifecycle_rows, _archive, summary = apply_job_lifecycle_state(
        deduped_rows=[],
        lifecycle_rows={"rockbite-1": entry},
        finished_at="2026-12-17T12:00:00+00:00",
        allow_mark_missing=False,
        eligible_missing_sources=set(),
        source_evidence={
            "eligibleMissingSources": set(),
            "failedMissingSources": {"bamboohr_sources"},
            "skippedMissingSources": set(),
        },
        known_missing_evidence_sources={"bamboohr_sources"},
    )
    drained = lifecycle_rows["rockbite-1"]
    assert rows == []
    assert drained["availabilityStatus"] == "unavailable"
    assert drained["status"] == "likely_removed"
    assert drained["availabilityEvidence"]["kind"] == "non_job_provenance"
    assert drained["availabilityClosureOrigin"] == "non_job_provenance"
    assert summary["preservedBecauseSourceFailed"] == 0


def test_source_specific_noise_gate_drops_provider_non_job_rows() -> None:
    assert looks_like_source_specific_static_noise_row(
        title="AI Principles",
        job_link="https://rockbitegames.bamboohr.com/platform/recruiting-software",
        source_name="bamboohr_sources",
    )
    assert looks_like_source_specific_static_noise_row(
        title="Post a job for free",
        job_link="https://gamejobs.work/jobs/new",
        source_name="static_source::static:listing_url:https://gamejobs.work/category/environment-artist",
    )
    assert not looks_like_source_specific_static_noise_row(
        title="Senior Unity Technical Artist",
        job_link="https://gamepoint.bamboohr.com/careers/262",
        source_name="bamboohr_sources",
    )
    assert not looks_like_source_specific_static_noise_row(
        title="3D Artist",
        job_link="https://gamejobs.work/jobs/3d-artist-414787d0",
        source_name="static_source::static:listing_url:https://gamejobs.work/category/environment-artist",
    )
