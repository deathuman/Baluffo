"""Regression tests for non-job article pages (NetEase LinkedIn top-content, blogs)."""

from __future__ import annotations

from collections import Counter
from typing import Any

from src.jobs.adapters.plugins.static._rendered_cards import extract_rendered_card_jobs
from src.jobs.adapters.static_detail_heuristics_filter import add_detail_link
from src.jobs.common.non_job_rows import (
    is_non_job_provider_row,
    looks_like_non_job_link,
    looks_like_non_job_title,
)
from src.jobs.finalize_row_sanitize import sanitize_finalize_rows_with_stats
from src.jobs.models import CanonicalJob
from src.jobs.reporting_summary import build_pipeline_summary

_NETEASE_SOURCE = (
    "static_source::static:listing_url:https://www.linkedin.com/company/netease-games/jobs/"
)
_NETEASE_ARTICLE_ROWS = (
    (
        "🧭 How to Set Priorities as a Leader",
        "https://www.linkedin.com/top-content/leadership/strategic-decision-making/"
        "how-to-set-priorities-as-a-leader?trk=keyword-landing-homepage_l3_topic",
    ),
    (
        "🚀️ Tips for Strategic Career Planning",
        "https://www.linkedin.com/top-content/career/career-path-development/"
        "tips-for-strategic-career-planning?trk=keyword-landing-homepage_l3_topic",
    ),
    (
        "🚀️ Tips for Optimizing Your LinkedIn Profile",
        "https://www.linkedin.com/top-content/career/resume-tips/"
        "tips-for-optimizing-your-linkedin-profile?trk=keyword-landing-homepage_l3_topic",
    ),
    (
        "🚀️ Tips for Curating a Professional Network",
        "https://www.linkedin.com/top-content/career/building-professional-credibility/"
        "tips-for-curating-a-professional-network?trk=keyword-landing-homepage_l3_topic",
    ),
    (
        "🚀️ How to Find the Right Mentor for Your Career",
        "https://www.linkedin.com/top-content/career/mentorship-coaching/"
        "how-to-find-the-right-mentor-for-your-career?trk=keyword-landing-homepage_l3_topic",
    ),
    (
        "😊 How Leaders Foster Psychological Safety",
        "https://www.linkedin.com/top-content/employee-experience/mental-health-in-workplaces/"
        "how-leaders-foster-psychological-safety?trk=keyword-landing-homepage_l3_topic",
    ),
)
_NETEASE_REAL_JOB_ROWS = (
    (
        "Technical Designer",
        "https://sg.linkedin.com/jobs/view/technical-designer-at-netease-games-4494324086",
    ),
    (
        "Senior Product Operations Specialist",
        "https://sg.linkedin.com/jobs/view/"
        "senior-product-operations-specialist-at-netease-games-4485448869",
    ),
    (
        "SG Campus Recruitment - Software Engineer",
        "https://sg.linkedin.com/jobs/view/"
        "sg-campus-recruitment-software-engineer-at-netease-games-4499626929",
    ),
)
_OTHER_SOURCE_REAL_JOB_ROWS = (
    (
        "Customer Support Champion",
        "https://dathost.net/blog/were-hiring-a-customer-support-champion",
        "google_sheets",
    ),
    (
        "Community Manager",
        "https://www.fellowtraveller.games/blog/job-opportunity-community-manager",
        "google_sheets_1er2oaxo",
    ),
    (
        "Video and Capture Artist",
        "https://ninedotsstudio.com/blog/were-hiring-nous-engageons-video-and-capture-artist"
        "-artiste-video-et-capture-3",
        "google_sheets",
    ),
    (
        "Senior Gameplay Programmer",
        "https://example.com/jobs/senior-gameplay-programmer",
        "static_source::static:listing_url:https://example.com/careers",
    ),
)


def _row(**overrides: Any) -> CanonicalJob:
    payload: dict[str, Any] = {
        "title": "Senior Unity Technical Artist",
        "company": "Example Games",
        "jobLink": "https://example.com/jobs/senior-unity-technical-artist",
        "source": _NETEASE_SOURCE,
        "sourceJobId": "static:1",
        "sector": "Game",
    }
    payload.update(overrides)
    return CanonicalJob.from_mapping(payload)


def test_live_netease_top_content_articles_are_non_job_but_real_jobs_are_kept() -> None:
    for title, link in _NETEASE_ARTICLE_ROWS:
        assert looks_like_non_job_link(link), link
        assert looks_like_non_job_title(title), title
        assert is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    for title, link in _NETEASE_REAL_JOB_ROWS:
        assert not looks_like_non_job_link(link), link
        assert not is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    for title, link, _source in _OTHER_SOURCE_REAL_JOB_ROWS:
        assert not looks_like_non_job_link(link), link
        assert not is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)


def test_other_live_netease_top_content_rows_are_non_job() -> None:
    for title, link in (
        (
            "Top Content",
            "https://www.linkedin.com/top-content"
            "?trk=keyword-landing-homepage_guest_nav_menu_topContent",
        ),
        (
            "Networking for Professionals",
            "https://www.linkedin.com/top-content/career/networking-for-professionals",
        ),
        ("Leadership", "https://www.linkedin.com/top-content/leadership"),
        (
            "Career Advancement Tips",
            "https://www.linkedin.com/top-content/career/career-advancement-tips",
        ),
        (
            "Balancing Leadership Responsibilities",
            "https://www.linkedin.com/top-content/leadership/balancing-leadership-responsibilities",
        ),
    ):
        assert looks_like_non_job_link(link), link
        assert is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)


def test_other_source_blog_and_top_content_paths_are_non_job() -> None:
    for title, link in (
        (
            "Twitch panels: which ones to add, and the one link that keeps them current",
            "https://linktr.ee/blog/twitch-panels",
        ),
        (
            "Raise the Game: Leading a successful game development team",
            "https://productmadness.com/blog/leading-a-successful-dev-team",
        ),
        (
            "Three Perspectives on Serious Games",
            "https://whatsthehubbub.nl/blog/2015/04/three-perspectives-on-serious-games",
        ),
        ("The Community Blog", "https://forums.obsidian.net/blogs/blog/10-the-community-blog"),
        (
            "Recruiting at Kolibri Games",
            "https://kolibrigames.com/blog/recruiting-at-kolibri-games",
        ),
        (
            "Ux game design",
            "https://www.massive.se/blog/recruitment/my-top-5-portfolio-tips-ux-game-design",
        ),
        ("Training & Development", "https://www.linkedin.com/top-content/training-development"),
        ("Guides", "https://linktr.ee/guides"),
        ("All Guides", "https://www.polygon.com/guides"),
        (
            "Inside the Mind Behind Animal Company",
            "https://www.animalcompanyvr.com/press/building-marketable-sustainable-vr-lessons"
            "-from-animalcompanys-breakout-growth-at-meta-connect-2025",
        ),
    ):
        assert looks_like_non_job_link(link), link
        assert is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)


def test_blog_and_news_hiring_announcements_keep_real_jobs() -> None:
    for title, link in (
        ("Game Designer", "https://studio.example/blog/we-are-hiring"),
        ("Producer", "https://studio.example/blog/jobs"),
        ("Data Analyst", "https://studio.example/press/join-our-team"),
        ("Software Engineer", "https://studio.example/careers/news/join-us"),
    ):
        assert not looks_like_non_job_link(link), link
        assert not is_non_job_provider_row({"title": title, "jobLink": link}), (title, link)
    for link in (
        "https://studio.example/blog/hiring-for-technical-roles-at-kolibri-games",
        "https://studio.example/blog/recruiting-at-kolibri-games",
    ):
        assert looks_like_non_job_link(link), link


def test_editorial_article_title_guard_is_narrow() -> None:
    plain_titles = (
        "How to Set Priorities as a Leader",
        "How Leaders Foster Psychological Safety",
        "How to Find the Right Mentor for Your Career",
        "Tips for Curating a Professional Network",
        "Tips for Optimizing Your LinkedIn Profile",
        "Tips for Strategic Career Planning",
    )
    for title in (*plain_titles, *(title for title, _ in _NETEASE_ARTICLE_ROWS)):
        assert looks_like_non_job_title(title), title
    for title in (
        "Lead Environment Artist",
        "Content Marketing Manager",
        "Customer Support Champion",
        "Community Manager",
        "Video and Capture Artist",
        "Senior Game Designer",
        "Career Coach",
        "Head of Marketing",
    ):
        assert not looks_like_non_job_title(title), title


def test_add_detail_link_rejects_editorial_top_content_paths() -> None:
    detail_links: list[tuple[str, str]] = []
    detail_seen: set[str] = set()
    seen_links: set[str] = set()
    link_rejections: Counter[str] = Counter()

    add_detail_link(
        detail_links,
        detail_seen,
        seen_links,
        link_rejections,
        candidate_url="https://example.org/top-content/career/mentorship-coaching/"
        "how-to-find-the-right-mentor-for-your-career",
        anchor_text="How to Find the Right Mentor for Your Career",
        enforce_heuristics=False,
        page_url="https://example.org/careers",
        source={"company": "Example"},
        default_path_tokens=[],
        default_query_keys=[],
    )

    assert detail_links == []
    assert link_rejections["non_job_url"] == 1


def test_extract_rendered_card_jobs_drops_live_netease_articles_and_keeps_real_jobs() -> None:
    article_anchors = (
        *_NETEASE_ARTICLE_ROWS,
        (
            "Twitch panels: which ones to add, and the one link that keeps them current",
            "https://linktr.ee/blog/twitch-panels",
        ),
        (
            "Raise the Game: Leading a successful game development team",
            "https://productmadness.com/blog/leading-a-successful-dev-team",
        ),
    )
    html = (
        "<html><body><ul>"
        + "".join(
            f'<li><a href="{link}">{title}</a></li>'
            for title, link in (*article_anchors, *_NETEASE_REAL_JOB_ROWS)
        )
        + "</ul></body></html>"
    )

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.linkedin.com/company/netease-games/jobs/",
        company="Netease Games",
        source_id="static:listing_url:https://www.linkedin.com/company/netease-games/jobs/",
        allow_any_anchor=True,
    )

    assert {row["title"] for row in rows} == {title for title, _ in _NETEASE_REAL_JOB_ROWS}
    assert {row["jobLink"] for row in rows} == {link for _, link in _NETEASE_REAL_JOB_ROWS}


def test_finalize_cleanup_removes_old_netease_articles_with_count_and_is_idempotent() -> None:
    rows = [
        _row(title=title, company="Netease Games", jobLink=link, sourceJobId="")
        for title, link in _NETEASE_ARTICLE_ROWS
    ]
    rows.extend(
        _row(title=title, company="Netease Games", jobLink=link)
        for title, link in _NETEASE_REAL_JOB_ROWS
    )
    rows.extend(
        _row(title=title, company="Example", jobLink=link, source=source)
        for title, link, source in _OTHER_SOURCE_REAL_JOB_ROWS
    )

    kept, observed_clean, stats = sanitize_finalize_rows_with_stats(rows, observed_rows=[])

    assert observed_clean == []
    assert stats == {
        "nonJobRowsRemoved": len(_NETEASE_ARTICLE_ROWS),
        "nonJobRowsRemovedByGroup": {"linkedin_top_content": len(_NETEASE_ARTICLE_ROWS)},
    }
    expected_links = {link for _, link in _NETEASE_REAL_JOB_ROWS}
    expected_links.update(link for _, link, _ in _OTHER_SOURCE_REAL_JOB_ROWS)
    assert {row.jobLink for row in kept} == expected_links
    assert all("/top-content/" not in row.jobLink for row in kept)

    kept_again, _, stats_again = sanitize_finalize_rows_with_stats(kept, observed_rows=[])

    assert stats_again == {"nonJobRowsRemoved": 0, "nonJobRowsRemovedByGroup": {}}
    assert [row.jobLink for row in kept_again] == [row.jobLink for row in kept]


def test_pipeline_summary_reports_non_job_rows_removed() -> None:
    summary = build_pipeline_summary(
        {},
        [],
        [],
        0,
        False,
        0,
        0,
        0,
        json_bytes=0,
        light_json_bytes=0,
        non_job_rows_removed=6,
        non_job_rows_removed_by_group={"linkedin_top_content": 6},
    )
    assert summary["nonJobRowsRemoved"] == 6
    assert summary["nonJobRowsRemovedByGroup"] == {"linkedin_top_content": 6}
