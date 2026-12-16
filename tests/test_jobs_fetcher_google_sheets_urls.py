"""Google Sheets URL ladder rules across every configured sheet source."""

from __future__ import annotations

import pytest

from src import jobs_fetcher as jf
from src.exceptions import AdapterValidationError


def test_google_sheets_403_on_export_falls_back_to_gviz() -> None:
    csv_text = (
        "Company,City,Country,Job Title,Link\n"
        "Studio A,Berlin,DE,Gameplay Programmer,https://example.com/jobs/1\n"
    )
    calls: list[str] = []

    def fetch_text(url: str, _timeout_s: int) -> str:
        calls.append(url)
        if "/export?format=csv" in url:
            raise RuntimeError(f"HTTP 403 for {url}")
        return csv_text

    jobs = jf.run_google_sheets_source(
        fetch_text=fetch_text,
        timeout_s=15,
        retries=2,
        backoff_s=0.0,
        sheet_id="public-sheet-export-403",
        gid="0",
    )

    assert [job["title"] for job in jobs] == ["Gameplay Programmer"]
    assert len(calls) == 2
    assert calls[0].endswith("/export?format=csv&gid=0")
    assert calls[1].endswith("/gviz/tq?tqx=out:csv&gid=0")


def test_every_google_sheets_source_uses_export_then_gviz_for_its_sheet_and_gid() -> None:
    sources = jf.GOOGLE_SHEETS_SOURCES
    assert len(sources) == 3
    for source in sources:
        sheet_id = source["sheetId"]
        gid = source["gid"]
        urls = jf.google_sheet_candidate_urls(sheet_id, gid)
        assert urls[0] == (
            f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}"
        )
        assert urls[1] == (
            f"https://docs.google.com/spreadsheets/d/{sheet_id}/gviz/tq?tqx=out:csv&gid={gid}"
        )


def test_every_google_sheets_source_gets_csv_from_old_export_url_directly() -> None:
    csv_text = (
        "Company,City,Country,Job Title,Link\n"
        "Studio A,Berlin,DE,Gameplay Programmer,https://example.com/jobs/1\n"
    )
    for source in jf.GOOGLE_SHEETS_SOURCES:
        calls: list[str] = []
        export_url = jf.google_sheet_candidate_urls(source["sheetId"], source["gid"])[0]

        def fetch_text(
            url: str,
            _timeout_s: int,
            _calls: list[str] = calls,
            _export_url: str = export_url,
        ) -> str:
            _calls.append(url)
            if url == _export_url:
                return csv_text
            raise AssertionError(f"Unexpected URL: {url}")

        jobs = jf.run_google_sheets_source(
            fetch_text=fetch_text,
            timeout_s=15,
            retries=0,
            backoff_s=0.0,
            sheet_id=source["sheetId"],
            gid=source["gid"],
        )
        assert [job["title"] for job in jobs] == ["Gameplay Programmer"]
        assert len(calls) == 1
        assert "/export?format=csv" in calls[0]


@pytest.mark.parametrize("status_code", [401, 403])
def test_google_sheets_all_direct_denials_stop_before_mirrors_without_retrying(
    status_code: int,
) -> None:
    """Only after export, gviz and pub all refuse access does the ladder stop."""
    calls: list[str] = []

    def fetch_text(url: str, _timeout_s: int) -> str:
        calls.append(url)
        raise RuntimeError(f"HTTP {status_code} for {url}")

    with pytest.raises(AdapterValidationError) as excinfo:
        jf.run_google_sheets_source(
            fetch_text=fetch_text,
            timeout_s=15,
            retries=2,
            backoff_s=0.0,
            sheet_id="private-sheet",
            gid="7",
        )

    assert len(calls) == 3
    assert "/export?format=csv" in calls[0]
    assert "/gviz/tq?tqx=out:csv" in calls[1]
    assert "/pub?output=csv" in calls[2]
    assert not any("allorigins" in url for url in calls)
    assert len(excinfo.value.errors) == 3
    assert all(f"HTTP {status_code}" in error for error in excinfo.value.errors)
