"""Track C adapter regressions for shared location parsing."""

from __future__ import annotations

from src.jobs.adapters.html_parsers import parse_jobpostings_from_html
from src.jobs.pipeline_finalize import _apply_final_location_quality_guardrail
from tests.helpers.job_fixtures import _fixture


def test_teamtailor_jsonld_keeps_delft_netherlands_location() -> None:
    rows = parse_jobpostings_from_html(
        _fixture("teamtailor_job.html"),
        base_url="https://career.paradoxplaza.com/jobs/6926996-game-programmer",
        fallback_company="Paradox Interactive",
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["city"] == "Delft"
    assert row["country"] == "NL"
    assert row["locations"] == [{"city": "Delft", "country": "NL"}]
    assert row["locationSummary"] == "Delft, NL"


def test_jsonld_remote_job_uses_applicant_country_requirement() -> None:
    html = """
    <html><head><script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "JobPosting",
      "title": "Support Escalations Specialist",
      "url": "https://findgamejobs.com/job/greenhouse-roblox-8496858",
      "hiringOrganization": {"name": "Roblox"},
      "jobLocationType": "TELECOMMUTE",
      "applicantLocationRequirements": [{"@type": "Country", "name": "Canada"}]
    }
    </script></head><body></body></html>
    """

    rows = parse_jobpostings_from_html(
        html,
        base_url="https://findgamejobs.com/job/greenhouse-roblox-8496858",
        fallback_company="FindGameJobs",
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["country"] == "CA"
    assert row["locationSummary"] == "Remote, CA"
    assert row["workType"] == "Remote"


def test_jsonld_remote_job_without_applicant_location_keeps_country_blank() -> None:
    html = """
    <html><head><script type="application/ld+json">
    {
      "@context": "https://schema.org",
      "@type": "JobPosting",
      "title": "Support Escalations Specialist",
      "url": "https://findgamejobs.com/job/remote-no-country",
      "hiringOrganization": {"name": "Roblox"},
      "jobLocationType": "TELECOMMUTE"
    }
    </script></head><body></body></html>
    """

    rows = parse_jobpostings_from_html(
        html,
        base_url="https://findgamejobs.com/job/remote-no-country",
        fallback_company="FindGameJobs",
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["country"] == ""
    assert row["locationSummary"] == "Remote"
    assert row["workType"] == "Remote"


def test_google_sheets_city_only_row_uses_lookup_without_unknown_country() -> None:
    from src import jobs_fetcher as jf

    rows, drop_reasons, _stats = jf.canonicalize_google_sheets_rows(
        [
            {
                "sourceJobId": "sheet-1",
                "title": "Senior Gameplay Programmer",
                "company": "Finitude GmbH",
                "city": "Delft",
                "country": "Unknown",
                "workType": "Onsite",
                "contractType": "Full-time",
                "jobLink": "https://finitude.example/jobs/senior-gameplay-programmer",
                "sector": "Game",
            }
        ],
        source="google_sheets",
        fetched_at="2026-03-20T00:00:00Z",
    )

    assert not drop_reasons
    assert len(rows) == 1
    row = rows[0]
    payload = row if isinstance(row, dict) else row.to_dict()
    assert payload["city"] == "Delft"
    assert payload["country"] == "NL"
    assert payload["locationSummary"] == "Delft, NL"
    assert "Unknown" not in payload["locationSummary"]


def test_finalize_pipeline_cleans_existing_rows_without_manual_command() -> None:
    rows = [
        {
            "title": "Old Published Row",
            "company": "Example Studio",
            "city": "Remote",
            "country": "Remote",
            "locationSummary": "Remote",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/old",
        }
    ]
    report = _apply_final_location_quality_guardrail(rows)
    assert report["invalidLocationFieldCount"] > 0
    assert rows[0]["city"] == ""
    assert rows[0]["country"] == ""
    assert rows[0]["locationSummary"] == "Remote"
    assert rows[0]["workType"] == "Remote"
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0
