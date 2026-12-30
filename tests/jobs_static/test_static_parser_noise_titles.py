from __future__ import annotations

import json

import pytest

from scripts.jobs_artifact_quality_gate import analyze_jobs_artifact
from src.jobs.adapters.static_detail_heuristics import (
    is_known_non_job_detail_url,
    process_detail_html,
)
from src.jobs.adapters.static_scrapy import _normalize_job
from src.jobs.common.non_job_rows import looks_like_non_job_link, looks_like_non_job_title
from src.jobs.page_gating import (
    looks_like_job_title_candidate,
    looks_like_server_template_artifact,
    looks_like_static_parser_noise_title,
)
from tests.helpers.job_fixtures import _fixture_json


def _write_json(path: object, rows: list[dict[str, str]]) -> None:
    with open(str(path), "w", encoding="utf-8") as handle:
        json.dump(rows, handle, ensure_ascii=False)


@pytest.mark.parametrize(
    "title",
    _fixture_json("inline/jobs_static/test_static_parser_noise_titles_26.json"),
)
def test_jobs_artifact_quality_gate_blocks_static_parser_noise_titles(
    tmp_path: object, title: str
) -> None:
    artifact = str(tmp_path) + "/jobs-unified.json"
    _write_json(
        artifact,
        [
            {
                "id": "1",
                "title": title,
                "company": "Example Games",
                "jobLink": "https://example.com/jobs/1",
                "source": "static_source::static:listing_url:https://example.com/careers",
                "sourceJobId": "static:example:1",
            }
        ],
    )

    report = analyze_jobs_artifact(artifact)

    assert report["status"] == "blocked"
    assert report["counts"]["parserNoiseTitleLeaks"] == 1
    assert report["blocked"]["parserNoiseTitleExamples"][0]["title"] == title


@pytest.mark.parametrize(
    "title",
    [
        "This website uses cookies",
        "Unity Webshop Terms of Use",
        "https://www.sportspired.com/legal/terms-and-conditions",
        "Talent Community",
        "Join Talent Community",
        "Click here to go back to our Careers page",
        "apply here",
        "Was Doom really 3D or was it '2.5D'? The creators discuss their promise",
        "Pillars of Eternity: Characters Builds, Strategies & the Unity Engine (Spoiler Warning!)",
        "заполнить анкету",
        "HARDWARE BUYING GUIDES",
        "Open Games (1...e5)",
    ],
)
def test_live_junk_title_rules_are_static_parser_noise(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)


@pytest.mark.parametrize(
    "title",
    [
        "API Integration Engineer",
        "API",
        "Senior API Developer",
        "Lead Programmer, API & Tools",
    ],
)
def test_real_api_titles_are_not_parser_noise(title: str) -> None:
    assert not looks_like_static_parser_noise_title(title)


def test_jobs_artifact_quality_gate_keeps_real_static_titles(tmp_path: object) -> None:
    artifact = str(tmp_path) + "/jobs-unified.json"
    _write_json(
        artifact,
        [
            {
                "id": "1",
                "title": "Senior Game Designer",
                "company": "Example Games",
                "jobLink": "https://example.com/jobs/senior-game-designer",
                "source": "static_source::static:listing_url:https://example.com/careers",
                "sourceJobId": "static:example:1",
            },
            {
                "id": "2",
                "title": "Chef d'équipe, Artiste technique",
                "company": "Example Studio",
                "jobLink": "https://example.com/jobs/lead-technical-artist",
                "source": "static_source::static:listing_url:https://example.com/careers",
                "sourceJobId": "static:example:2",
            },
        ],
    )

    report = analyze_jobs_artifact(artifact)

    assert report["counts"]["parserNoiseTitleLeaks"] == 0


@pytest.mark.parametrize(
    "title",
    [
        "Your browser does not support the video tag.",
        "Dev insights",
        "Welcome To Talentnetwork",
        "Find a thrilling career in game development.",
        "Skip to main content",
        "Skip to content",
        "JavaScript is required to view this page.",
        '<link rel="stylesheet" href="/wp-content/x.css">',
        "<div class='fl-row fl-row-fixed-width'>",
        "Dizzaract FZ LLC .css-1jtd2m7{inline-size:1.5rem;block-size:1.5rem;}",
        "Have an account? Log in",
        "Join the community",
        "Reply",
        "Vacancies",
    ],
)
def test_static_parser_noise_titles_are_classified_as_noise(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)


@pytest.mark.parametrize(
    "title",
    [
        '.css-ttson6{font-family:"Roboto","Helvetica","Arial",sans-serif;font-weight:500}',
        ".sendgrid-subscription-widget input { padding: .5em .5em .55em; }",
        'const t="undefined"!=typeof HTMLImageElement&&"loading"in HTMLImageElement.prototype',
        "#nprogress{pointer-events:none}#nprogress .bar{background:#FFCE27;position:fixed}",
        '{"title": "Senior Dev", "company": "Example"}',
        "REQUIREMENTS",
        "On-site",
        "Odpowiedz na ofertę",
        "Join the Community",
        "Register",
        "Login",
        "Home",
        "FAQ",
        "Recruit",
        "Read more",
        "홈",
        "重置",
        "首頁",
        "또는",
        "搜索",
    ],
)
def test_static_parser_code_and_ui_noise_titles_are_classified_as_noise(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)


@pytest.mark.parametrize(
    "title",
    [
        "Senior Game Designer",
        "Chef d'équipe, Artiste technique",
        "営業",
        "企画",
        "Technical Artist",
        "QA Analyst",
        "UI/UX Designer",
        "3D Environment Artist",
        "Level Designer (m/f/d)",
        "Member of Technical Staff : Dev Extension {Backend}",
        "Engineer - Platform {Remote}",
    ],
)
def test_static_parser_noise_classifier_keeps_real_titles(title: str) -> None:
    assert not looks_like_static_parser_noise_title(title)


def test_jobs_artifact_quality_gate_keeps_single_brace_token_titles(tmp_path: object) -> None:
    artifact = str(tmp_path) + "/jobs-unified.json"
    _write_json(
        artifact,
        [
            {
                "id": "1",
                "title": "Member of Technical Staff : Dev Extension {Backend}",
                "company": "Devrev",
                "jobLink": "https://job-boards.greenhouse.io/devrev/jobs/5736862004",
                "source": "greenhouse_boards",
                "sourceJobId": "greenhouse:devrev:5736862004",
            }
        ],
    )

    report = analyze_jobs_artifact(artifact)

    assert report["counts"]["parserNoiseTitleLeaks"] == 0
    assert report["status"] != "blocked"


@pytest.mark.parametrize(
    "title",
    _fixture_json("inline/jobs_static/test_static_parser_noise_titles_26.json"),
)
def test_static_parser_noise_classifier_flags_audit_evidence_titles(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)


@pytest.mark.parametrize(
    "url",
    [
        "https://gamejobs.co/search?c=Zynga",
        "https://gamejobs.co/search?t=Audio",
        "http://on-5.com/jobs?replytocom=52",
        "https://account.ycombinator.com/authenticate?continue=https%3A%2F%2Fwww.workatastartup.com%2Fapplication%3Fsignup_job_id%3D90564",
    ],
)
def test_static_non_job_detail_urls_reject_sampled_directory_noise(url: str) -> None:
    assert is_known_non_job_detail_url(url)


def test_static_scrapy_normalization_rejects_sampled_directory_noise_row() -> None:
    assert (
        _normalize_job(
            {
                "title": "Reply",
                "company": "On5",
                "jobLink": "http://on-5.com/jobs?replytocom=52",
                "sourceJobId": "reply-52",
            },
            {"name": "On5", "studio": "On5"},
        )
        is None
    )


def test_static_scrapy_normalization_rejects_itch_inherited_title_mismatch() -> None:
    assert (
        _normalize_job(
            {
                "title": "Creative Director",
                "company": "Teo Chhim",
                "jobLink": "https://itch.io/j/30/senior-systems-designer",
                "sourceJobId": "itch-30",
            },
            _fixture_json("inline/jobs_static/test_static_parser_noise_titles_273.json"),
        )
        is None
    )


def test_static_scrapy_normalization_keeps_itch_title_matching_slug() -> None:
    row = _normalize_job(
        {
            "title": "Senior Systems Designer",
            "company": "Example Studio",
            "jobLink": "https://itch.io/j/30/senior-systems-designer",
            "sourceJobId": "itch-30",
        },
        _fixture_json("inline/jobs_static/test_static_parser_noise_titles_273.json"),
    )

    assert row is not None
    assert row["title"] == "Senior Systems Designer"


def test_static_scrapy_normalization_rejects_teamtailor_speculative_application_title() -> None:
    assert (
        _normalize_job(
            {
                "title": "Initiativbewerbung - Playa Games",
                "company": "Stillfront",
                "jobLink": "https://playagames.teamtailor.com/jobs/5852132-initiativbewerbung-praktikum-werkstudierende-playa-games",
                "sourceJobId": "stillfront-playa",
            },
            {
                "name": "static_source::static:listing_url:https://www.stillfront.com/en/career/join-the-team/",
                "studio": "Stillfront",
            },
        )
        is None
    )


def test_static_scrapy_normalization_keeps_off_tenant_teamtailor_job_for_sheet_source() -> None:
    row = _normalize_job(
        {
            "title": "Executive Assistant",
            "company": "Stillfront",
            "jobLink": "https://stillfrontgroup.teamtailor.com/jobs/8855307-executive-assistant",
            "sourceJobId": "stillfront-executive-assistant",
        },
        {
            "name": "static_source::static:listing_url:https://www.stillfront.com/en/career/join-the-team/",
            "studio": "Stillfront",
        },
    )

    assert row is not None
    assert row["title"] == "Executive Assistant"


def test_nav_and_corporate_page_labels_are_rejected() -> None:
    for title in ("My account", "Alternative Link", "Our culture", "Join the team"):
        assert looks_like_static_parser_noise_title(title)
    for url in (
        "https://www.miniclip.com/content-and-conduct-policy",
        "https://www.stillfront.com/en/governance/board-of-directors",
        "https://www.stillfront.com/en/investors/analysts-and-estimates",
    ):
        assert looks_like_non_job_link(url)


def test_scrum_master_is_a_job_title_candidate() -> None:
    assert looks_like_job_title_candidate("Scrum Master")
    assert not looks_like_static_parser_noise_title("Scrum Master")


@pytest.mark.parametrize(
    "title",
    [
        "Details",
        "Apply",
        "Apply now",
        "View",
        "View details",
        "More details",
        "Read more",
        "Learn more",
        "All jobs",
        "Skip to jobs search results",
        "Open Roles",
        "Current Openings",
        "Now Hiring",
        "We're Hiring Creative Designers",
        "Join Our Team of Programmers",
        "Designer Interview",
        "Guidelines",
        "联系我们",
        "首页",
        "応募する",
        "給与",
        "時給",
        "採用情報",
        "RECRUIT 採用情報",
    ],
)
def test_shared_nav_cta_legal_cjk_and_article_titles_are_static_noise(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)
    assert not looks_like_job_title_candidate(title)


@pytest.mark.parametrize(
    "title",
    [
        "Legal Counsel",
        "Legal Assistant",
        "Director of Legal",
        "Senior Legal Officer",
        "Privacy Engineer",
        "Scrum Master",
    ],
)
def test_shared_role_hints_keep_legal_and_scrum_master_jobs(title: str) -> None:
    assert looks_like_job_title_candidate(title)
    assert not looks_like_static_parser_noise_title(title)


def test_cjk_recruiter_role_is_not_ui_noise() -> None:
    assert not looks_like_static_parser_noise_title("採用担当（新卒／キャリア）*正社員・契約社員")


def test_social_hiring_announcement_is_not_generic_non_job_title() -> None:
    assert not looks_like_non_job_title("We're hiring a Technical Artist at Nebula Games")


def test_fragment_links_are_shared_non_job_links() -> None:
    assert looks_like_non_job_link("#marketing-user-acquisition")
    assert looks_like_non_job_link("#apply")
    assert looks_like_non_job_link("https://example.com/careers#openings") is False


def test_section_path_slugs_stay_non_job_for_generic_department_words() -> None:
    assert looks_like_non_job_link("https://www.miniclip.com/games/web")
    assert looks_like_non_job_link("https://example.com/news/data")


@pytest.mark.parametrize(
    "title",
    [
        "New Moon Production",
        "PROJECTS",
        "Work Environment",
        "BIG FARM STORY",
        "Product Owner",
        "VP, Ventures",
    ],
)
def test_generic_section_words_are_not_job_title_candidates(title: str) -> None:
    assert not looks_like_job_title_candidate(title)


@pytest.mark.parametrize(
    "title",
    [
        "Composer",
        "Game Tester",
        "Video Editor",
        "3D Modeler",
        "3D Generalist",
        "Head of Studio",
    ],
)
def test_extra_role_nouns_are_job_title_candidates(title: str) -> None:
    assert looks_like_job_title_candidate(title)
    assert not looks_like_static_parser_noise_title(title)


@pytest.mark.parametrize(
    "title",
    [
        "Main Products About us Careers Blog",
        "Haven't found a role for you?",
        "Haven’t found a role for you?",
    ],
)
def test_navigation_run_and_general_application_cta_are_static_noise(title: str) -> None:
    assert looks_like_static_parser_noise_title(title)
    assert not looks_like_job_title_candidate(title)


def test_static_scrapy_normalization_keeps_normal_same_site_static_job_row() -> None:
    row = _normalize_job(
        {
            "title": "Senior Systems Designer",
            "company": "Example Studio",
            "jobLink": "https://example.com/jobs/senior-systems-designer",
            "sourceJobId": "example-senior-systems-designer",
        },
        {
            "name": "static_source::static:listing_url:https://example.com/jobs",
            "studio": "Example Studio",
        },
    )

    assert row is not None
    assert row["jobLink"] == "https://example.com/jobs/senior-systems-designer"


def test_static_scrapy_normalization_rejects_static_container_artifact_row() -> None:
    assert (
        _normalize_job(
            {
                "title": "Creative",
                "company": "Example Studio",
                "jobLink": "https://example.com/careers/creative",
                "sourceJobId": "example-creative",
            },
            _fixture_json("inline/jobs_static/test_static_parser_noise_titles_345.json"),
        )
        is None
    )


def test_static_scrapy_normalization_keeps_real_role_with_container_word() -> None:
    row = _normalize_job(
        {
            "title": "Creative Producer",
            "company": "Example Studio",
            "jobLink": "https://example.com/careers/creative-producer",
            "sourceJobId": "example-creative-producer",
        },
        _fixture_json("inline/jobs_static/test_static_parser_noise_titles_345.json"),
    )

    assert row is not None
    assert row["title"] == "Creative Producer"


def test_static_detail_fallback_rejects_talentnetwork_parser_noise_title() -> None:
    result = process_detail_html(
        detail="https://koeitecmo.vn/en",
        detail_title="Welcome To Talentnetwork",
        detail_html="""
            <html>
              <head><title>Welcome To Talentnetwork</title></head>
              <body>
                <h1>Welcome To Talentnetwork</h1>
                <p>Job description</p>
                <p>Requirements</p>
                <a href="/apply">Apply now</a>
              </body>
            </html>
        """,
        fetch_ms=1,
        cache_hit=False,
        company="Koei Tecmo Vietnam",
        source_name="static_source::static:listing_url:https://koeitecmo.vn",
        source={},
        ignored_link_titles=set(),
    )

    assert result["rows"] == []
    assert result["rejectedClassification"] == "dead_listing_page"
    assert "Welcome To Talentnetwork" in result["rejectedExample"]


def test_static_detail_fallback_keeps_real_talent_job_title() -> None:
    result = process_detail_html(
        detail="https://example.com/jobs/talent-acquisition-manager",
        detail_title="Talent Acquisition Manager",
        detail_html="""
            <html>
              <head><title>Talent Acquisition Manager</title></head>
              <body>
                <h1>Talent Acquisition Manager</h1>
                <p>Job description</p>
                <p>Requirements</p>
                <a href="/apply">Apply now</a>
              </body>
            </html>
        """,
        fetch_ms=1,
        cache_hit=False,
        company="Example Studio",
        source={},
        source_name="static_source::static:listing_url:https://example.com/careers",
        ignored_link_titles=set(),
    )

    assert len(result["rows"]) == 1
    assert result["rows"][0]["title"] == "Talent Acquisition Manager"


@pytest.mark.parametrize(
    "text",
    [
        "'+$Esapi.Encoder().Encodeforhtml(Data['Website'])+ '",
        "'+$ESAPI.encoder().encodeForHTMLAttribute(data['website'])+'",
        "https://bkomstudios.zohorecruit.com/jobs/'+$ESAPI.encoder().encodeForHTMLAttribute(data['website'])+'",
    ],
)
def test_server_template_artifacts_are_rejected(text: str) -> None:
    """The zoho ESAPI/velocity template leak class (BKOM/PlaySimple 2026-03
    junk rows + 2026-09-10 run-over-run error flap) must read as noise so it
    is rejected at both row and detail-candidate ingestion."""
    assert looks_like_server_template_artifact(text)
    assert looks_like_static_parser_noise_title(text)


@pytest.mark.parametrize(
    "text",
    [
        # Konami's EJS href template (the 2026-09-10 400ing candidate class)
        "https://www.konami.com/games/us/en/jobs/<%= official_site %>",
        "/jobs/<%= official_site %>",
        "<%= data.title %>",
        # Generic ERB/EJS code seams
        "<% if (jobs.length) { %>",
        # JS ${...} interpolation seams
        "https://example.com/careers/${jobId}",
        "/jobs/view/${id}?ref=${source}",
    ],
)
def test_client_template_artifacts_are_rejected(text: str) -> None:
    """Client-side template seams (EJS/ERB <%= %>, JS ${}) that leak into
    listing HTML must read as noise so they are rejected at detail-candidate
    ingestion instead of 400ing run-over-run (the Konami flap)."""
    assert looks_like_server_template_artifact(text)
    assert looks_like_static_parser_noise_title(text)


def test_detail_candidate_ingestion_rejects_konami_template_url() -> None:
    """End-to-end ingestion pin: the exact Konami href template (2026-09-10
    hold-tail Wave 0) must never become a detail candidate — fetching it
    returns HTTP 400 and errors the source run-over-run."""
    from src.jobs.adapters.static_listing_state import _append_detail_candidate

    detail_links: list = []
    detail_seen: set[str] = set()
    seen_links: set[str] = set()

    added = _append_detail_candidate(
        detail_links,
        detail_seen,
        seen_links,
        candidate_url="https://www.konami.com/games/us/en/jobs/<%= official_site %>",
        anchor_text="Official site",
        depth=0,
        parent_url="https://www.konami.com/games/us/en/jobs/",
    )

    assert added is False
    assert detail_links == []

    # A real URL on the same page still becomes a candidate.
    added_real = _append_detail_candidate(
        detail_links,
        detail_seen,
        seen_links,
        candidate_url="https://www.konami.com/games/us/en/jobs/",
        anchor_text="Careers",
        depth=0,
        parent_url="https://www.konami.com/games/us/en/jobs/",
    )
    assert added_real is True
    assert len(detail_links) == 1


@pytest.mark.parametrize(
    "text",
    [
        "Senior Java Developer",
        "Salary: $100k+ bonus",
        "C++ Developer ($80k-$120k)",
        "https://bkomstudios.zohorecruit.com/jobs/Careers",
        # Query strings with $ or % are legitimate URLs, not template seams
        "https://example.com/jobs?salary=$100k&ref=x",
        "https://example.com/jobs?encoded=a%40b%2Fc",
        "100% guaranteed offer",
    ],
)
def test_legitimate_titles_and_urls_pass(text: str) -> None:
    assert not looks_like_server_template_artifact(text)
