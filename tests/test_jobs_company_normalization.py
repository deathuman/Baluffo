"""Company label normalization for board suffixes."""

from src import jobs_fetcher as jf
from src.jobs.common.heuristics import normalize_company_value


def test_normalize_company_value_strips_careers_board_suffix() -> None:
    cases = [
        ("Tencent_Careers", "Tencent"),
        ("SEGA_Careers", "SEGA"),
        ("King_External_Careers", "King_External"),
        ("Studio-Careers", "Studio"),
        ("Studio Careers", "Studio"),
        ("Careers", "Careers"),
        ("Riot Games", "Riot Games"),
    ]
    for raw, expected in cases:
        assert normalize_company_value(raw) == expected, raw


def test_canonicalize_job_strips_careers_suffix_from_workday_company() -> None:
    row = jf.canonicalize_job(
        {
            "title": "Technical Artist",
            "company": "Tencent_Careers",
            "city": "Singapore",
            "country": "SG",
            "workType": "Onsite",
            "contractType": "Unknown",
            "jobLink": "https://tencent.wd1.myworkdayjobs.com/Tencent_Careers/job/Singapore/Technical-Artist_R1",
            "sector": "Game",
            "sourceJobId": "workday:r1",
        },
        source="workday_sources",
        fetched_at=jf.now_iso(),
    )

    assert row is not None
    assert row.company == "Tencent"
