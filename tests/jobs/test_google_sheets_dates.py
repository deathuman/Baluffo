from __future__ import annotations

from src import jobs_fetcher as jf
from src.jobs.common.datetime_utils import parse_datetime, to_iso


def test_parse_google_sheets_csv_reads_date_column_formats() -> None:
    csv_text = (
        "Company,City,Country,Title,Link,Added\n"
        "Studio A,Berlin,DE,Gameplay Programmer,https://example.com/jobs/1,24 Mar 2026\n"
        "Studio B,Paris,FR,Technical Artist,https://example.com/jobs/2,07.10.2025\n"
        "Studio C,London,GB,Level Designer,https://example.com/jobs/3,2026-03-10\n"
    )
    rows = jf.parse_google_sheets_csv(csv_text)
    assert [row["postedAt"] for row in rows] == [
        "24 Mar 2026",
        "07.10.2025",
        "2026-03-10",
    ]
    assert to_iso(rows[0]["postedAt"]) == "2026-03-24T00:00:00+00:00"
    assert to_iso(rows[1]["postedAt"]) == "2025-10-07T00:00:00+00:00"
    assert to_iso(rows[2]["postedAt"]) == "2026-03-10T00:00:00+00:00"
    assert parse_datetime("24 Mar 2026") is not None
    assert parse_datetime("07.10.2025") is not None


def test_parse_google_sheets_csv_reads_posted_date_header() -> None:
    csv_text = (
        "Company,City,Country,Title,Link,Date Posted\n"
        "Studio A,Amsterdam,NL,Gameplay Programmer,https://example.com/jobs/1,24 Mar 2026\n"
    )
    rows = jf.parse_google_sheets_csv(csv_text)
    assert len(rows) == 1
    assert rows[0]["postedAt"] == "24 Mar 2026"


def test_parse_google_sheets_csv_reads_added_header_for_job_type_link_headers() -> None:
    csv_text = (
        "Company,Job,Job Type,City,Link,Added\n"
        "Studio A,Gameplay Programmer,Full-Time,Berlin,https://example.com/jobs/1,2026-03-10\n"
    )
    rows = jf.parse_google_sheets_csv(csv_text)
    assert len(rows) == 1
    assert rows[0]["postedAt"] == "2026-03-10"
