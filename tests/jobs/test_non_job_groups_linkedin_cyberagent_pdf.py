"""Regression tests for non-job groups: LinkedIn, CyberAgent, and job PDFs."""

from __future__ import annotations

from typing import Any

import pytest

from src.jobs.common.non_job_rows import (
    classify_non_job_row,
    is_non_job_provider_row,
    normalize_pdf_job_title,
)

GOOGLE_SHEETS_SOURCE = "google_sheets_1er2oaxo"
CYBERAGENT_SOURCE = "static:listing_url:https://www.cyberagent.co.jp/careers/"


def _payload(title: str, link: str, source: str, **extra: Any) -> dict[str, Any]:
    return {"title": title, "jobLink": link, "source": source, **extra}


# --- LinkedIn feed/share links ---------------------------------------------


@pytest.mark.parametrize(
    ("title", "link"),
    [
        (
            "Environment Artist",
            "https://www.linkedin.com/feed/update/urn:li:activity:7530640927808327680",
        ),
        (
            "Technical Artist",
            "https://www.linkedin.com/feed/update/urn:li:activity:7520642368539131904",
        ),
        (
            "Unity Developer",
            "https://www.facebook.com/sharer/sharer.php?u=nordcurrent.com/careers/unity-developer/",
        ),
        (
            "Senior Game Programmer",
            "https://www.facebook.com/share.php?title=senior-game-programmer",
        ),
        (
            "Environment Artist",
            "https://twitter.com/intent/tweet?url=https%3A%2F%2Fexample.com%2Fjobs%2F1",
        ),
        (
            "Senior Game Programmer",
            "https://www.linkedin.com/feed/",
        ),
    ],
)
def test_linkedin_feed_and_share_links_are_rejected(title: str, link: str) -> None:
    payload = _payload(title, link, GOOGLE_SHEETS_SOURCE)
    group = classify_non_job_row(payload, source=GOOGLE_SHEETS_SOURCE)
    assert group in {"linkedin_feed", "share_links"}, (title, link, group)
    assert is_non_job_provider_row(payload, source=GOOGLE_SHEETS_SOURCE)


def test_social_profile_share_link_with_real_job_title_is_share_links() -> None:
    payload = _payload(
        "Unity Developer",
        "https://www.facebook.com/nordcurrent",
        "static:listing_url:https://nordcurrent.com/careers",
    )
    assert classify_non_job_row(payload, source=payload["source"]) == "share_links"
    assert is_non_job_provider_row(payload, source=payload["source"])


# --- CyberAgent events -----------------------------------------------------


@pytest.mark.parametrize(
    ("title", "link"),
    [
        (
            "募集中 サイバーエージェント流「企画書の作り方講座」",
            "https://www.cyberagent.co.jp/careers/students/event/detail/id=1",
        ),
        (
            "イベント終了 Career Sprint",
            "https://www.cyberagent.co.jp/careers/students/event/detail/id=2",
        ),
        (
            "募集終了 キャリア相談会",
            "https://www.cyberagent.co.jp/careers/students/career_event/detail/id=3",
        ),
        (
            "株式会社Cygames",
            "https://recruit.cygames.co.jp/career",
        ),
        (
            "学生向け技術職紹介",
            "https://www.cyberagent.co.jp/careers/students/tech",
        ),
    ],
)
def test_cyberagent_event_and_seminar_pages_are_rejected(title: str, link: str) -> None:
    payload = _payload(title, link, CYBERAGENT_SOURCE)
    assert classify_non_job_row(payload, source=CYBERAGENT_SOURCE) == "cyberagent_event"


def test_cyberagent_real_opening_on_event_path_is_kept() -> None:
    payload = _payload(
        "募集中 【学生インターンシップ】サイバーエージェントが仕掛けるスポーツ領域の新規事業！"
        "機械学習エンジニア大募集！WINTICKET エンジニアコース(2028)",
        "https://www.cyberagent.co.jp/careers/students/event/detail/id=33847",
        CYBERAGENT_SOURCE,
    )
    assert classify_non_job_row(payload, source=CYBERAGENT_SOURCE) == ""


# --- Job PDFs --------------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "link"),
    [
        (
            "Art Director",
            "https://slipgate.example/wp-content/uploads/ENG-Slipgate-Ironworks-Art-Director.pdf",
        ),
        (
            "Game Director",
            "https://astragon.example/careers/Game_Director.pdf",
        ),
        (
            "Unity_Programmer.pdf",
            "https://salmi.example/careers/Unity_Programmer.pdf",
        ),
        (
            "Senior_Designer.pdf",
            "https://salmi.example/careers/Senior_Designer.pdf",
        ),
    ],
)
def test_real_job_pdfs_are_kept_and_titles_normalized(title: str, link: str) -> None:
    payload = _payload(title, link, "static:listing_url:https://slipgate.example/careers")
    assert classify_non_job_row(payload, source=payload["source"]) == ""
    if ".pdf" in title.lower() or "_" in title:
        assert normalize_pdf_job_title(title) == title.replace(".pdf", "").replace("_", " ")


@pytest.mark.parametrize(
    ("title", "link"),
    [
        (
            "Руководство для тестировщиков",
            "https://targem.ru/job/wp-content/uploads/rukovodstvo-dlya-testirovshhikov.pdf",
        ),
        (
            "Tiltfactor research paper",
            "https://tiltfactor.org/wp-content/uploads/paper.pdf",
        ),
        (
            "FTC Guides",
            "https://balor.example/guides.pdf",
        ),
        (
            "Nintendo Switch 2 specs",
            "https://example.com/specs.pdf",
        ),
    ],
)
def test_non_job_pdfs_and_guides_are_rejected(title: str, link: str) -> None:
    payload = _payload(title, link, "static:listing_url:https://example.com/careers")
    assert classify_non_job_row(payload, source=payload["source"]) == "non_job_pdf"
