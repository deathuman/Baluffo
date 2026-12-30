"""Regression tests for static-site non-job cruft from the 2026-12-20 audit."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.common.non_job_rows import (
    classify_non_job_row,
    is_non_job_provider_row,
    looks_like_non_job_link,
)


def _payload(title: str, link: str, source: str, **extra: Any) -> dict[str, Any]:
    return {"title": title, "jobLink": link, "source": source, **extra}


def test_static_rss_facet_and_interview_pages_are_non_jobs_but_detail_links_stay() -> None:
    source = "static:listing_url:https://wildbrain-career.talent-soft.com/job/list-of-jobs.aspx"
    for link in (
        "https://wildbrain-career.talent-soft.com/handlers/offerRss.ashx?LCID=1033&Rss_Profile=3350",
        "https://wildbrain-career.talent-soft.com/job/list-of-jobs.aspx?changefacet=1&facet_JobFamily=3239",
        "https://wildbrain-career.talent-soft.com/job/list-of-jobs.aspx?facet_JobCountry=2526",
        "https://wildbrain-career.talent-soft.com/job/all-rss-feeds.aspx",
        "https://www.marv.jp/career/interview/8195",
    ):
        assert looks_like_non_job_link(link), link
        assert classify_non_job_row(_payload("Senior Artist", link, source)), link

    for link in (
        "https://wildbrain-career.talent-soft.com/job/job-vancouver-technical-artist.aspx",
        "https://www.marv.jp/career/recruit/engineer/",
        "https://example.com/jobs/interview-coordinator",
    ):
        assert not looks_like_non_job_link(link), link
        assert not classify_non_job_row(_payload("Senior Artist", link, source)), link


# --- Static site cruft -----------------------------------------------------


@pytest.mark.parametrize(
    ("title", "link", "source"),
    [
        # D1 articles/blog/forum/spotlight
        (
            "Why Direct Website PG Slot is the Future of Online Gaming",
            "https://www.thelordzgamesstudio.com/why-direct-website-pg-slot-is-the-future-of-online-gaming",
            "static:listing_url:https://www.thelordzgamesstudio.com/starting-a-career",
        ),
        (
            "Direct Website PG Slot is the Future of Online Gaming",
            "https://www.thelordzgamesstudio.com/why-direct-website-pg-slot-is-the-future-of-online-gaming",
            "static:listing_url:https://www.thelordzgamesstudio.com/starting-a-career",
        ),
        (
            "Team member spotlight: Senior Development Tester Chris Castro",
            "https://www.redlynx.com/spotlight-on-chris-castro",
            "static:listing_url:https://www.redlynx.com/careers/",
        ),
        (
            "Three Perspectives on Serious Games",
            "https://whatsthehubbub.nl/blog/2015/04/three-perspectives-on-serious-games",
            "static:listing_url:https://whatsthehubbub.nl/join-us",
        ),
        (
            "Recruiting at Kolibri Games",
            "https://kolibrigames.com/blog/recruiting-at-kolibri-games",
            "static:listing_url:https://kolibrigames.com/career/",
        ),
        # D2 images/assets/RSS/PDF guides
        (
            "Zada",
            "https://schellgames.com/media/pages/careers/zada/jpeg-min.jpg",
            "static:listing_url:https://schellgames.com/careers",
        ),
        (
            "Town Hall Lounge, dining hall and event space in one",
            "https://www.innogames.com/media/career/office/office-town-hall-wide.webp",
            "static:listing_url:https://www.innogames.com/career/",
        ),
        (
            "RSS",
            "https://workwithindies.com/careers/rss.xml",
            "static:listing_url:https://workwithindies.com/careers",
        ),
        (
            "Руководство для тестировщиков",
            "https://targem.ru/job/wp-content/uploads/rukovodstvo-dlya-testirovshhikov.pdf",
            "static:listing_url:https://targem.ru/job/",
        ),
        # D3 social/media/external
        (
            "Youtube",
            "https://www.youtube.com/c/LifeatVNG",
            "static:listing_url:https://vng.com.vn",
        ),
        (
            "Wordscapes Facebook Community",
            "https://www.facebook.com/wordscapes.game",
            "static:listing_url:https://peoplefun.com/careers",
        ),
        (
            "WEBSITE",
            "https://store.steampowered.com/app/3251280/",
            "static:listing_url:https://ef.games",
        ),
        (
            "Sign Out",
            "https://wordpress.com/website-builder",
            "static:listing_url:https://fallentreegames.com/jobs/",
        ),
        # D4 legal/account/policy/support
        (
            "Sign Out",
            "https://www.konamigaming.com/careers/SignOut",
            "static:listing_url:https://www.konamigaming.com/careers",
        ),
        (
            "Request Account",
            "https://www.konamigaming.com/request-an-account",
            "static:listing_url:https://www.konamigaming.com/careers",
        ),
        (
            "Register for an account",
            "https://jobs.aardman.com/registration.aspx",
            "static:listing_url:https://www.aardman.com/careers/",
        ),
        (
            "Parents guide",
            "https://cubicgames.com/parents",
            "static:listing_url:https://cubicgames.com/job/",
        ),
        (
            'Unity Data Processing Addendum ("DPA")',
            "https://unity.com/legal/unity-data-processing-addendum-dpa",
            "static:listing_url:https://unity.com/careers",
        ),
        (
            "Web Plugins (STARS Reports Guide etc.)",
            "https://support.igt.com/apps/web-plugins.aspx",
            "static:listing_url:https://www.igt.com/explore-igt/careers",
        ),
        # D5 language switchers
        (
            "日本語",
            "https://unity.com/ja/careers/positions",
            "static:listing_url:https://unity.com/careers",
        ),
        (
            "简体中文",
            "https://loftia.gg/cn/jobs?lang=zh-CN",
            "static:listing_url:https://loftia.gg/jobs",
        ),
        (
            "Русский",
            "https://wargaming.com/ru/careers",
            "static:listing_url:https://wargaming.com/careers",
        ),
        # D6 numeric pages
        (
            "77",
            "https://www.compulsiongames.com/78",
            "static:listing_url:https://www.compulsiongames.com",
        ),
        (
            "109",
            "https://ttkgames.com/4",
            "static:listing_url:https://ttkgames.com",
        ),
        # D7 placeholders/nav/root
        (
            "Website",
            "https://sixdays.com/",
            "static:listing_url:https://sixdays.com/careers",
        ),
        (
            "Website design by Top Left Design London",
            "https://www.topleftdesign.com/",
            "static:listing_url:https://www.greenmangaming.com/company/jobs/",
        ),
        (
            "Vacancy",
            "https://aratog.com/vacancy",
            "static:listing_url:https://aratog.com/career",
        ),
        (
            "Work with us",
            "https://abigames.com.vn/career",
            "static:listing_url:https://abigames.com.vn/career/",
        ),
        (
            "Why work with us →",
            "https://say.games/jobs/reasons",
            "static:listing_url:https://say.games/jobs/",
        ),
        (
            "SEE OPEN POSITIONS",
            "https://recruiting.paylocity.com/Recruiting/Jobs/All/abc",
            "static:listing_url:https://designworksgaming.com/careers/",
        ),
        (
            "Interns & Fellows",
            "https://www.schellgames.com/careers",
            "static:listing_url:https://www.schellgames.com/careers",
        ),
    ],
)
def test_static_site_cruft_groups_are_rejected(title: str, link: str, source: str) -> None:
    payload = _payload(title, link, source)
    group = classify_non_job_row(payload, source=source)
    assert group in {"static_cruft", "linktree", "non_job_pdf"}, (title, link, group)
    assert is_non_job_provider_row(payload, source=source)


@pytest.mark.parametrize(
    ("title", "link", "source"),
    [
        (
            "Senior Gameplay Programmer",
            "https://example.com/jobs/senior-gameplay-programmer",
            "static:listing_url:https://example.com/careers",
        ),
        (
            "API Integration Engineer",
            "https://example.com/jobs/api-integration-engineer",
            "static:listing_url:https://example.com/careers",
        ),
        (
            "Technical Artist",
            "https://qloc.elevato.net/en/technical-artist,j,240",
            "static:listing_url:https://qloc.elevato.net/en/",
        ),
        (
            "Senior Gameplay Programmer",
            "https://skillshot.pl/jobs/senior-gameplay-programmer",
            "static:listing_url:https://example.com/careers",
        ),
        (
            "Senior Unity Technical Artist",
            "https://gamepoint.bamboohr.com/careers/262",
            "bamboohr_sources",
        ),
        (
            "Gameplay Programmer",
            "https://tsumea.com/games-jobs/senior-gameplay-programmer",
            "static:listing_url:https://example.com/careers",
        ),
        (
            "シネマティックアニメーター*正社員・契約社員",
            "https://hrmos.co/pages/bandainamcostudios/jobs/050_0100_an010_0500_0040",
            "static:listing_url:https://www.bandainamcostudios.com/recruit/career",
        ),
        (
            "開発サポートコーディネーター",
            "https://hrmos.co/pages/bandainamcostudios/jobs/050_0060_et010_0500_0010",
            "static:listing_url:https://www.bandainamcostudios.com/recruit/career",
        ),
        (
            "バックオフィス業務アシスタント*パートナー社員",
            "https://hrmos.co/pages/bandainamcostudios/jobs/050_0140_di010_0500_0010",
            "static:listing_url:https://www.bandainamcostudios.com/recruit/career",
        ),
    ],
)
def test_static_lanes_keep_real_jobs_and_partner_job_boards(
    title: str, link: str, source: str
) -> None:
    payload = _payload(title, link, source)
    assert classify_non_job_row(payload, source=source) == ""
