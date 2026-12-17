from __future__ import annotations

from src.jobs.adapters.parsers.structured_listing import parse_bamboohr_jobs_html


def test_bamboohr_parser_does_not_count_board_root_as_job() -> None:
    html = """
    <a href="https://beamdog.bamboohr.com/careers">View Current Openings</a>
    <a href="/jobs">Jobs</a>
    """

    jobs, next_pages = parse_bamboohr_jobs_html(
        html,
        "https://beamdog.bamboohr.com/careers",
        fallback_company="Beamdog",
    )

    assert jobs == []
    assert next_pages == []


def test_bamboohr_parser_keeps_real_job_links() -> None:
    html = '<a href="/jobs/view/gameplay-programmer">Gameplay Programmer</a>'

    jobs, _next_pages = parse_bamboohr_jobs_html(
        html,
        "https://beamdog.bamboohr.com/careers",
        fallback_company="Beamdog",
    )

    assert len(jobs) == 1
    assert jobs[0]["title"] == "Gameplay Programmer"
    assert jobs[0]["jobLink"] == "https://beamdog.bamboohr.com/jobs/view/gameplay-programmer"


def test_bamboohr_parser_rejects_marketing_homepage_links() -> None:
    html = """
    <a href="https://rockbitegames.bamboohr.com/platform/recruiting-software">Platform</a>
    <a href="https://rockbitegames.bamboohr.com/why-bamboohr/">Why BambooHR</a>
    <a href="https://rockbitegames.bamboohr.com/webinars">Webinars</a>
    <a href="https://rockbitegames.bamboohr.com/signup">Sign Up</a>
    <a href="https://app.bamboohr.com/login">Log In</a>
    <a href="https://privacy.bamboohr.com/">Privacy</a>
    <a href="https://documentation.bamboohr.com/docs/getting-started">Docs</a>
    <a href="https://rockbitegames.bamboohr.com/careers/list">Careers List</a>
    <a href="https://rockbitegames.bamboohr.com/careers/262">Senior Unity Technical Artist</a>
    """

    jobs, _next_pages = parse_bamboohr_jobs_html(
        html,
        "https://rockbitegames.bamboohr.com/careers",
        fallback_company="Rockbite Games",
    )

    assert [job["jobLink"] for job in jobs] == ["https://rockbitegames.bamboohr.com/careers/262"]


def test_bamboohr_parser_keeps_old_style_view_php_job_links() -> None:
    html = '<a href="https://redbarrels.bamboohr.com/jobs/view.php?id=49">Technical Animator</a>'

    jobs, _next_pages = parse_bamboohr_jobs_html(
        html,
        "https://redbarrels.bamboohr.com/jobs",
        fallback_company="Red Barrels",
    )

    assert [job["jobLink"] for job in jobs] == [
        "https://redbarrels.bamboohr.com/jobs/view.php?id=49"
    ]


def test_bamboohr_parser_rejects_marketing_host_job_paths() -> None:
    html = """
    <a href="https://www.bamboohr.com/careers/sales">Sales</a>
    <a href="https://bamboohr.com/careers/support">Support</a>
    <a href="https://beamdog.bamboohr.com/careers/262">Gameplay Programmer</a>
    """

    jobs, _next_pages = parse_bamboohr_jobs_html(
        html,
        "https://beamdog.bamboohr.com/careers",
        fallback_company="Beamdog",
    )

    assert [job["jobLink"] for job in jobs] == ["https://beamdog.bamboohr.com/careers/262"]
