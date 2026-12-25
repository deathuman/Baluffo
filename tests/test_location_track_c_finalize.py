"""Track C all-row idempotent location finalization."""

from __future__ import annotations

import copy
from typing import Any

from src.jobs.pipeline_finalize import _apply_final_location_quality_guardrail


def _dirty_published_snapshot() -> list[dict[str, Any]]:
    return [
        {
            "title": "Tools Programmer",
            "company": "Studio A",
            "city": "Berlin",
            "country": "Unknown",
            "locations": [{"city": "Berlin", "country": "Unknown"}],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "google_sheets",
            "jobLink": "https://example.com/a",
        },
        {
            "title": "Engineer",
            "company": "Studio B",
            "city": "Cambridge",
            "country": "",
            "locationSummary": "Cambridge",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/b",
        },
        {
            "title": "Artist",
            "company": "Studio C",
            "city": "Springfield",
            "country": "Unknown",
            "locationSummary": "Springfield, Unknown",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/c",
        },
        {
            "title": "Remote Artist",
            "company": "Studio D",
            "city": "Remote",
            "country": "Remote",
            "locationSummary": "Remote",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/d",
        },
        {
            "title": "Remote US Artist",
            "company": "Studio E",
            "city": "Remote",
            "country": "US",
            "locationSummary": "Remote, US",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/e",
        },
        {
            "title": "Environment Artist",
            "company": "Studio F",
            "city": "width | tweak",
            "country": "UI",
            "locations": [
                {"city": "width | tweak", "country": "UI"},
                {"city": "Frankfurt am Main", "country": "DE"},
                {"city": "Balneário Camboriú", "country": "BR"},
            ],
            "locationSummary": "width | tweak, UI",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/f",
        },
        {
            "title": "Right to Work",
            "company": "Studio G",
            "city": "но вы всегда можете отправить резюме",
            "country": "unknown",
            "locationSummary": "но вы всегда можете отправить резюме, unknown",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/g",
        },
        {
            "title": "Mystery Role",
            "company": "Studio H",
            "city": "",
            "country": "",
            "locationSummary": "",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/h",
        },
    ]


def test_track_c_guardrail_recleans_all_published_rows_and_is_idempotent() -> None:
    rows = _dirty_published_snapshot()
    untouched = copy.deepcopy(rows[-1])

    report = _apply_final_location_quality_guardrail(rows)

    assert report["totalRows"] == len(rows)
    assert int(report["invalidLocationFieldCount"]) > 0

    assert (rows[0]["city"], rows[0]["country"]) == ("Berlin", "DE")
    assert rows[0]["locations"] == [{"city": "Berlin", "country": "DE"}]
    assert rows[0]["locationSummary"] == "Berlin, DE"

    assert (rows[1]["city"], rows[1]["country"]) == ("Cambridge", "GB")
    assert rows[1]["locationSummary"] == "Cambridge, GB"

    assert (rows[2]["city"], rows[2]["country"]) == ("Springfield", "")
    assert rows[2]["locationSummary"] == "Springfield"

    assert (rows[3]["city"], rows[3]["country"]) == ("", "")
    assert rows[3]["locationSummary"] == "Remote"
    assert rows[3]["workType"] == "Remote"

    assert (rows[4]["city"], rows[4]["country"]) == ("", "US")
    assert rows[4]["locationSummary"] == "Remote, US"
    assert rows[4]["workType"] == "Remote"

    assert (rows[5]["city"], rows[5]["country"]) == ("Frankfurt am Main", "DE")
    assert rows[5]["locations"] == [
        {"city": "Frankfurt am Main", "country": "DE"},
        {"city": "Balneário Camboriú", "country": "BR"},
    ]
    assert rows[5]["locationSummary"] == ("Frankfurt am Main, DE | Balneário Camboriú, BR")

    assert (rows[6]["city"], rows[6]["country"], rows[6]["locationSummary"]) == ("", "", "")

    assert rows[7] == untouched
    for row in rows:
        assert str(row.get("country", "")).lower() not in {"unknown", "remote", "n/a"}
        assert str(row.get("city", "")).lower() != "remote"
        assert "unknown" not in str(row.get("locationSummary", "")).lower()

    snapshot = copy.deepcopy(rows)
    second = _apply_final_location_quality_guardrail(rows)
    assert second["invalidLocationFieldCount"] == 0
    assert rows == snapshot


def test_track_c_guardrail_preserves_remote_country_from_city_text() -> None:
    cases = [
        ("Remote, CA", "CA", "Remote, CA"),
        ("Remote (US)", "US", "Remote, US"),
        ("Remote - Germany", "DE", "Remote, DE"),
        ("US Remote", "US", "Remote, US"),
        ("Remote in US", "US", "Remote, US"),
    ]
    rows = [
        {
            "title": "Remote Role",
            "company": f"Studio {index}",
            "city": city,
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": f"https://example.com/remote-{index}",
        }
        for index, (city, _, _) in enumerate(cases)
    ]
    _apply_final_location_quality_guardrail(rows)
    for row, (_, country, summary) in zip(rows, cases, strict=True):
        assert row["city"] == ""
        assert row["country"] == country
        assert row["locationSummary"] == summary
        assert row["workType"] == "Remote"
        assert row["locations"] == [{"city": "", "country": country}]
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0


def test_track_c_guardrail_prefers_country_bearing_primary_location() -> None:
    rows = [
        {
            "title": "Environment Artist",
            "company": "Example Studio",
            "city": "Unity",
            "country": "",
            "locations": [
                {"city": "Unity", "country": ""},
                {"city": "Cebu", "country": "PH"},
            ],
            "locationSummary": "Unity | Cebu, PH",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/artist",
        }
    ]
    _apply_final_location_quality_guardrail(rows)
    assert (rows[0]["city"], rows[0]["country"]) == ("Cebu", "PH")
    assert rows[0]["locationSummary"] == "Unity | Cebu, PH"
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0


def test_track_c_guardrail_uses_explicit_title_location_when_fields_are_blank() -> None:
    rows = [
        {
            "title": "Marketing Manager - China",
            "company": "Yodo1",
            "city": "",
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/china",
        },
        {
            "title": "Junior Animator – UK",
            "company": "Spline Studios",
            "city": "",
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/uk",
        },
        {
            "title": "Environment Artist - Singapore",
            "company": "Example Studio",
            "city": "",
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "static_source::example",
            "jobLink": "https://example.com/singapore",
        },
        {
            "title": "Sr. Manager, QA - Unpublished R&D Product",
            "company": "Riot Games",
            "city": "",
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "greenhouse_boards",
            "jobLink": "https://example.com/qa",
        },
        {
            "title": "音楽制作ディレクター／歌唱曲／東京",
            "company": "Cygames",
            "city": "",
            "country": "",
            "locations": [],
            "locationSummary": "",
            "workType": "Onsite",
            "source": "hrmos",
            "jobLink": "https://hrmos.co/pages/cygames/jobs/0000297",
        },
    ]
    _apply_final_location_quality_guardrail(rows)
    assert (rows[0]["city"], rows[0]["country"], rows[0]["locationSummary"]) == (
        "",
        "CN",
        "CN",
    )
    assert (rows[1]["city"], rows[1]["country"], rows[1]["locationSummary"]) == (
        "",
        "GB",
        "GB",
    )
    assert (rows[2]["city"], rows[2]["country"], rows[2]["locationSummary"]) == (
        "Singapore",
        "SG",
        "Singapore, SG",
    )
    assert (rows[3]["city"], rows[3]["country"], rows[3]["locationSummary"]) == ("", "", "")
    assert (rows[4]["city"], rows[4]["country"], rows[4]["locationSummary"]) == (
        "Tokyo",
        "JP",
        "Tokyo, JP",
    )
    assert _apply_final_location_quality_guardrail(rows)["invalidLocationFieldCount"] == 0


def test_track_c_guardrail_is_a_noop_on_clean_rows() -> None:
    rows = [
        {
            "title": "Programmer",
            "company": "Studio",
            "city": "Berlin",
            "country": "DE",
            "locations": [{"city": "Berlin", "country": "DE"}],
            "locationSummary": "Berlin, DE",
            "workType": "Onsite",
            "source": "google_sheets",
            "jobLink": "https://example.com/clean",
        }
    ]
    before = copy.deepcopy(rows)
    first = _apply_final_location_quality_guardrail(rows)
    assert first["invalidLocationFieldCount"] == 0
    assert rows == before
    second = _apply_final_location_quality_guardrail(rows)
    assert second["invalidLocationFieldCount"] == 0
    assert rows == before
