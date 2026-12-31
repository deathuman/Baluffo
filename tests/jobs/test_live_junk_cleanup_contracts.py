from __future__ import annotations

from typing import Any

import pytest

from src.jobs.adapters.location_rules import site_text_location_reason
from src.jobs.adapters.parsers.location import (
    normalize_location_details,
    parse_generic_location_fields,
)
from src.jobs.common.non_job_rows import (
    is_non_job_provider_row,
    looks_like_generic_gamejobs_company,
    looks_like_non_job_link,
)
from src.jobs.dedup import CanonicalDeduplicator
from src.jobs.dedup_identity import _company_display_quality, company_preference_score
from src.jobs.finalize_row_sanitize import sanitize_finalize_rows_with_stats
from src.jobs.models import CanonicalJob


def _row(**overrides: Any) -> CanonicalJob:
    payload: dict[str, Any] = {
        "title": "Senior Unity Technical Artist",
        "company": "Example Games",
        "jobLink": "https://example.com/jobs/senior-unity-technical-artist",
        "source": "static",
        "sourceJobId": "static:1",
        "sector": "Game",
    }
    payload.update(overrides)
    return CanonicalJob.from_mapping(payload)


def test_junk_title_and_link_rules_drop_static_noise_but_keep_real_api_jobs() -> None:
    for title, link in (
        (
            "This website uses cookies",
            "https://www.gamerainteractive.it/cookie-policy",
        ),
        ("Unity Webshop Terms of Use", "https://unity.com/legal/webshop-terms"),
        (
            "https://www.sportspired.com/legal/terms-and-conditions",
            "https://www.sportspired.com/legal/terms-and-conditions",
        ),
        ("Talent Community", "https://careerviet.vn/vi/talentcommunity"),
        (
            "Join Talent Community",
            "https://recruitment.draftkings.com/flows/candidateportalsignup",
        ),
        (
            "Click here to go back to our Careers page",
            "https://www.yachtclubgames.com/careers",
        ),
        ("apply here", "https://igs.bamboohr.com/careers/43"),
        (
            "Was Doom really 3D or was it '2.5D'? The creators discuss their promise",
            "https://www.pcgamer.com/uk/games/fps/was-doom-really-3d-or-was-it-2-5d",
        ),
        (
            "Pillars of Eternity: Characters Builds, Strategies & the Unity Engine (Spoiler Warning!)",
            "https://forums.obsidian.net/profile/188866-pawlo16",
        ),
        ("заполнить анкету", "https://targem.ru/job/questionnaire"),
        ("HARDWARE BUYING GUIDES", "https://www.pcgamer.com/uk/games/hardware/buying-guides"),
        ("Open Games (1...e5)", "https://chessiverse.com/resources/openings/e5"),
    ):
        assert is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    for title, link in (
        ("API Integration Engineer", "https://example.com/jobs/api-integration-engineer"),
        ("API", "https://example.com/careers/api"),
        ("Senior API Developer", "https://example.com/jobs/senior-api-developer"),
        ("Lead Programmer, API & Tools", "https://gamejobs.work/jobs/lead-programmer-api"),
        ("Senior Unity Technical Artist", "https://gamepoint.bamboohr.com/careers/262"),
    ):
        assert not is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)


def test_non_job_rules_preserve_multilingual_plural_real_jobs_and_job_links() -> None:
    real_jobs = (
        (
            "Du liebst die Unreal Engine und willst beeindruckende 3D Welten zum Leben "
            "erwecken? Wir suchen Entwickler:innen mit Gespür für moderne Softwareentwicklung "
            "und Erfahrung in der Umsetzung von Echtzeit 3D Anwendungen.",
            "https://weltenbauer-software-entwicklung-gmbh.jobs.personio.de/job/623280?display=de",
        ),
        (
            "Do you prefer to collaborate with peers to define the work that you pursue, "
            "rather than simply follow a vision that's been set for you? If you're seeking an "
            "opportunity to work on genre-defining games with other world-class artists, "
            "consider joining Valve.",
            "https://www.valvesoftware.com/en/jobs?job_id=2",
        ),
        (
            "募集中 【学生インターンシップ】サイバーエージェントが仕掛けるスポーツ領域の新規事業！"
            "機械学習エンジニア大募集！WINTICKET エンジニアコース(2028)",
            "https://www.cyberagent.co.jp/careers/students/event/detail/id=33847",
        ),
        ("Designers Wanted", "https://example.com/jobs/designers-wanted"),
        ("Senior API Developers", "https://example.com/jobs/senior-api-developers"),
    )
    for title, link in real_jobs:
        assert not is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    assert not looks_like_non_job_link("https://example.com/games/level-designer")
    assert not looks_like_non_job_link("https://example.com/news/senior-gameplay-programmer")
    assert looks_like_non_job_link(
        "https://www.pcgamer.com/uk/games/fps/was-doom-really-3d-or-was-it-2-5d"
    )
    assert looks_like_non_job_link("https://example.com/resources/openings/e5")


def test_generic_gamejobs_company_detector_keeps_real_studio_names() -> None:
    for generic in (
        "Game Dev Studio based in Berlin",
        "Mobile Games Studio",
        "AAA Studio",
        "Portuguese Game Studio",
        "Unnannounced Game",
        "An Indie GameDev Collective, based in Italy. Makers of W********",
    ):
        assert looks_like_generic_gamejobs_company(generic), generic
    for real in (
        "Asobo Studio",
        "LEGO Digital Play",
        "Epic Games",
        "Tripledot Studios",
        "Wolcen Studio",
        "4A Games",
        "Next Level Games",
        "Beast Game Interactive",
        "Acid Pixel Studios",
        "Warforge Studio",
        "Unknown",
    ):
        if real == "Unknown":
            assert looks_like_generic_gamejobs_company(real)
        else:
            assert not looks_like_generic_gamejobs_company(real), real


def test_sanitize_finalize_rows_repairs_generic_gamejobs_company_from_description() -> None:
    rows = [
        _row(
            title="Environment Artist",
            company="Game Dev Studio based in Berlin",
            jobLink="https://gamejobs.work/jobs/environment-artist-2edf93a9",
            description="Point Blank Games is an independent game development studio.",
        ),
        _row(
            title="3D Artist",
            company="AAA Studio",
            jobLink="https://gamejobs.work/jobs/3d-artist-aaaaaaaa",
            description="We are a small team.",
        ),
        _row(
            title="3D Artist",
            company="Asobo Studio",
            jobLink="https://gamejobs.work/jobs/3d-artist-bbbbbbbb",
            description="Asobo Studio is hiring.",
        ),
        _row(
            title="API Integration Engineer",
            company="Example Games",
            jobLink="https://example.com/jobs/api-integration-engineer",
        ),
    ]
    sanitized, _, _ = sanitize_finalize_rows_with_stats(rows)
    assert [row.company for row in sanitized] == [
        "Point Blank Games",
        "Unknown",
        "Asobo Studio",
        "Example Games",
    ]
    assert sanitized[3].title == "API Integration Engineer"


def test_dedup_prefers_recovered_company_over_generic_gamejobs_label() -> None:
    seeded = _row(
        company="Game Dev Studio based in Berlin",
        jobLink="https://gamejobs.work/jobs/environment-artist-2edf93a9",
        availabilityId="availability-gamejobs-1",
        firstSeenAt="2026-12-09T22:22:12+00:00",
    )
    fetched = _row(
        company="Point Blank Games",
        jobLink="https://gamejobs.work/jobs/environment-artist-2edf93a9",
        city="Berlin",
        country="Germany",
        workType="Hybrid",
    )
    assert company_preference_score(seeded) < company_preference_score(fetched)
    assert _company_display_quality("Point Blank Games") > _company_display_quality(
        "Game Dev Studio based in Berlin"
    )
    deduped = CanonicalDeduplicator().process([seeded, fetched])
    assert len(deduped) == 1
    assert deduped[0].company == "Point Blank Games"


@pytest.mark.parametrize(
    "value",
    [
        "width",
        "tweak",
        "stretched",
        "banner",
        "excerpt",
        "attribute",
        "UI | Пройти наш спецкурс Targem Level up",
        "но вы всегда можете отправить резюме",
        "Dream Harvest Games — Brighton",
        "Fantasy | Deep Silver FISHLABS — Hamburg, DE",
        "26 12:27 PM' data",
        "pawn to drag Black's e",
        "White holds back the f",
        "Resume in…",
        "EverQuest House of Thule®",
        "Fun+People – Milo",
        "We feel that talent feeds talent",
    ],
)
def test_site_text_location_guard_rejects_live_junk_locations(value: str) -> None:
    assert site_text_location_reason(value)
    assert parse_generic_location_fields(value) == ("", "", "")
    assert normalize_location_details(value)["locations"] == []


@pytest.mark.parametrize(
    "value",
    [
        "Frankfurt am Main, DE",
        "Frankfurt am Main",
        "Balneário Camboriú",
        "Jakarta Selatan",
        "British Columbia",
        "Montreal – Canada",
        "Port St. Lucie, US",
        "Truth or Consequences",
        "Alcalá de Guadaíra",
        "Querétaro",
        "San Francisco, US",
        "London, GB",
        "Reykjavík, IS",
        "Toronto, ON, Canada",
        "Tokyo",
        "Remote",
        "Worldwide",
    ],
)
def test_site_text_location_guard_preserves_real_places(value: str) -> None:
    assert site_text_location_reason(value) == ""
