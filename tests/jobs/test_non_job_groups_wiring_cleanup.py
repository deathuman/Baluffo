"""Regression tests for non-job group fetch wiring and finalize cleanup."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from src import jobs_fetcher as jf
from src.jobs.adapters.community.google_sheets import parse_google_sheets_csv
from src.jobs.adapters.static_runtime import StaticSourceContext, drop_non_job_rows
from src.jobs.canonicalize_locations import canonicalize_job_with_reason
from src.jobs.finalize_row_sanitize import sanitize_finalize_rows, sanitize_finalize_rows_with_stats
from src.jobs.models import CanonicalJob
from src.pipeline_io import write_pipeline_rows_sidecar
from src.shared.json_io import read_json
from tests.helpers.temp_paths import workspace_tmpdir

WOLF_SOURCE = "static:listing_url:https://www.wolfhausgames.com"
LINKTREE_PODCAST_SOURCE = "static:listing_url:https://linktr.ee/survivaljobspod"
LINKTREE_CAREERS_SOURCE = "static:listing_url:https://linktr.ee/careers"
CYBERAGENT_SOURCE = "static:listing_url:https://www.cyberagent.co.jp/careers/"
GOOGLE_SHEETS_SOURCE = "google_sheets_1er2oaxo"


def _row(**overrides: Any) -> CanonicalJob:
    payload: dict[str, Any] = {
        "title": "Senior Gameplay Programmer",
        "company": "Example Games",
        "jobLink": "https://example.com/jobs/senior-gameplay-programmer",
        "source": "static",
        "sourceJobId": "row-1",
        "sector": "Game",
    }
    payload.update(overrides)
    return CanonicalJob.from_mapping(payload)


def _payload(title: str, link: str, source: str, **extra: Any) -> dict[str, Any]:
    return {"title": title, "jobLink": link, "source": source, **extra}


# --- Fetch wiring: canonicalize, static lane, Google Sheets ---------------


@pytest.mark.parametrize(
    ("title", "link", "source", "company"),
    [
        (
            "Webcams",
            "https://www.pcgamer.com/uk/hardware/streaming/webcams",
            WOLF_SOURCE,
            "Wolf Haus Games",
        ),
        (
            "Twitch panels",
            "https://linktr.ee/blog/twitch-panels",
            LINKTREE_PODCAST_SOURCE,
            "9FingerGames",
        ),
        (
            "Unity Data Processing Addendum",
            "https://unity.com/legal/unity-data-processing-addendum-dpa",
            "static:listing_url:https://unity.com/careers",
            "Unity",
        ),
        (
            "Environment Artist",
            "https://www.linkedin.com/feed/update/urn:li:activity:7530640927808327680",
            GOOGLE_SHEETS_SOURCE,
            "Overturn Studio",
        ),
        (
            "Unity Developer",
            "https://www.facebook.com/sharer/sharer.php?u=nordcurrent.com/careers/unity-developer/",
            "google_sheets",
            "Nordcurrent",
        ),
        (
            "募集終了 キャリア相談会",
            "https://www.cyberagent.co.jp/careers/students/event/detail/id=3",
            CYBERAGENT_SOURCE,
            "CyberAgent",
        ),
        (
            "Руководство для тестировщиков",
            "https://targem.ru/job/wp-content/uploads/rukovodstvo-dlya-testirovshhikov.pdf",
            "static:listing_url:https://targem.ru/job/",
            "Targem Games",
        ),
    ],
)
def test_canonicalize_job_rejects_live_non_job_groups(
    title: str, link: str, source: str, company: str
) -> None:
    raw = {"title": title, "company": company, "jobLink": link, "source": source}
    canonical, reason = canonicalize_job_with_reason(
        raw, source=source, fetched_at="2026-12-20T00:00:00Z"
    )
    assert canonical is None
    assert reason == "non_job_static_page"


def test_canonicalize_job_repairs_linktree_and_pdf_but_keeps_real_jobs() -> None:
    linktree, reason = canonicalize_job_with_reason(
        {
            "title": "about Staff Software Engineer, Earn",
            "company": "Studio Daimon Games",
            "jobLink": "https://linktr.ee/about/careers/staff-software-engineer-earn",
        },
        source=LINKTREE_CAREERS_SOURCE,
        fetched_at="2026-12-20T00:00:00Z",
    )
    assert reason == ""
    assert linktree is not None
    assert linktree.company == "Linktree"
    assert linktree.title == "Staff Software Engineer, Earn"

    pdf, reason = canonicalize_job_with_reason(
        {
            "title": "Unity_Programmer.pdf",
            "company": "Salmi Games",
            "jobLink": "https://salmi.example/careers/Unity_Programmer.pdf",
        },
        source="static:listing_url:https://salmi.example/careers",
        fetched_at="2026-12-20T00:00:00Z",
    )
    assert reason == ""
    assert pdf is not None
    assert pdf.title == "Unity Programmer"

    real, reason = canonicalize_job_with_reason(
        {
            "title": "Senior Gameplay Programmer",
            "company": "Example Games",
            "jobLink": "https://example.com/jobs/senior-gameplay-programmer",
        },
        source="static:listing_url:https://example.com/careers",
        fetched_at="2026-12-20T00:00:00Z",
    )
    assert reason == ""
    assert real is not None
    assert real.title == "Senior Gameplay Programmer"


class _StaticCtx:
    def __init__(self, source_ref: str, rows: list[dict[str, Any]]) -> None:
        self.kept_before = 0
        self.source = {"id": source_ref}
        self.source_name = source_ref
        self.jobs = rows
        self.entry_report: dict[str, Any] = {}

    @property
    def stats(self) -> dict[str, Any]:
        stats = self.entry_report.get("stats")
        if isinstance(stats, dict):
            return stats
        stats = {}
        self.entry_report["stats"] = stats
        return stats


def test_static_lane_boundary_drops_and_repairs_rows_once() -> None:
    ctx = _StaticCtx(
        WOLF_SOURCE,
        [
            _payload(
                "Webcams", "https://www.pcgamer.com/uk/hardware/streaming/webcams", WOLF_SOURCE
            ),
            _payload(
                "Senior Gameplay Programmer",
                "https://www.wolfhausgames.com/careers/senior-gameplay-programmer",
                WOLF_SOURCE,
            ),
        ],
    )
    assert drop_non_job_rows(cast(StaticSourceContext, ctx)) == 1
    assert ctx.stats["non_job_rows_dropped"] == 1
    assert ctx.stats["non_job_rows_dropped_by_group"] == {"wolf_haus": 1}
    assert [row["jobLink"] for row in ctx.jobs] == [
        "https://www.wolfhausgames.com/careers/senior-gameplay-programmer"
    ]
    assert drop_non_job_rows(cast(StaticSourceContext, ctx)) == 0

    linktree_ctx = _StaticCtx(
        LINKTREE_CAREERS_SOURCE,
        [
            _payload(
                "Twitter Love",
                "https://twitter.com/survivaljobspod?lang=en",
                LINKTREE_CAREERS_SOURCE,
            ),
            _payload(
                "about Staff Software Engineer, Earn",
                "https://linktr.ee/about/careers/staff-software-engineer-earn",
                LINKTREE_CAREERS_SOURCE,
                company="Studio Daimon Games",
            ),
        ],
    )
    assert drop_non_job_rows(cast(StaticSourceContext, linktree_ctx)) == 1
    assert linktree_ctx.jobs[0]["company"] == "Linktree"
    assert linktree_ctx.jobs[0]["title"] == "Staff Software Engineer, Earn"


def test_google_sheets_parser_rejects_feed_and_share_but_keeps_real_jobs() -> None:
    csv_text = (
        "Company,City,Country,Job Title,Job Link\n"
        "Overturn Studio,Rome,IT,Environment Artist,"
        "https://www.linkedin.com/feed/update/urn:li:activity:7530640927808327680\n"
        "Nordcurrent,Vilnius,LT,Unity Developer,"
        "https://www.facebook.com/sharer/sharer.php?u=nordcurrent.com/careers/unity-developer/\n"
        "Netease Games,Singapore,SG,Technical Designer,"
        "https://sg.linkedin.com/jobs/view/technical-designer-at-netease-games-4494324086\n"
        "DatHost,Remote,Remote,Customer Support Champion,"
        "https://dathost.net/blog/were-hiring-a-customer-support-champion\n"
        'Studio Daimon Games,Milan,IT,"about Staff Software Engineer, Earn",'
        "https://linktr.ee/about/careers/staff-software-engineer-earn\n"
    )
    rows = parse_google_sheets_csv(csv_text, source_name=GOOGLE_SHEETS_SOURCE)
    assert [row["jobLink"] for row in rows] == [
        "https://sg.linkedin.com/jobs/view/technical-designer-at-netease-games-4494324086",
        "https://dathost.net/blog/were-hiring-a-customer-support-champion",
        "https://linktr.ee/about/careers/staff-software-engineer-earn",
    ]
    assert rows[1]["title"] == "Customer Support Champion"
    assert rows[2]["company"] == "Linktree"
    assert rows[2]["title"] == "Staff Software Engineer, Earn"


# --- Finalize cleanup and summary ------------------------------------------


def test_finalize_cleanup_removes_all_groups_reports_counts_and_is_idempotent() -> None:
    non_job_rows = [
        _row(
            title="Webcams",
            jobLink="https://www.pcgamer.com/uk/hardware/streaming/webcams",
            source=WOLF_SOURCE,
        ),
        _row(
            title="Twitter Love",
            company="9FingerGames",
            jobLink="https://twitter.com/survivaljobspod?lang=en",
            source=LINKTREE_PODCAST_SOURCE,
        ),
        _row(
            title="Unity Data Processing Addendum",
            company="Unity",
            jobLink="https://unity.com/legal/unity-data-processing-addendum-dpa",
            source="static:listing_url:https://unity.com/careers",
        ),
        _row(
            title="Environment Artist",
            company="Overturn Studio",
            jobLink="https://www.linkedin.com/feed/update/urn:li:activity:7530640927808327680",
            source=GOOGLE_SHEETS_SOURCE,
        ),
        _row(
            title="Unity Developer",
            company="Nordcurrent",
            jobLink="https://www.facebook.com/sharer/sharer.php?u=nordcurrent.com/careers/unity-developer/",
            source="google_sheets",
        ),
        _row(
            title="募集終了 キャリア相談会",
            company="CyberAgent",
            jobLink="https://www.cyberagent.co.jp/careers/students/event/detail/id=3",
            source=CYBERAGENT_SOURCE,
        ),
        _row(
            title="Руководство для тестировщиков",
            company="Targem Games",
            jobLink="https://targem.ru/job/wp-content/uploads/rukovodstvo-dlya-testirovshhikov.pdf",
            source="static:listing_url:https://targem.ru/job/",
        ),
    ]
    real_rows = [
        _row(
            title="about Staff Software Engineer, Earn",
            company="Studio Daimon Games",
            jobLink="https://linktr.ee/about/careers/staff-software-engineer-earn",
            source=LINKTREE_CAREERS_SOURCE,
            sourceJobId="linktree-1",
        ),
        _row(
            title="Unity_Programmer.pdf",
            company="Salmi Games",
            jobLink="https://salmi.example/careers/Unity_Programmer.pdf",
            source="static:listing_url:https://salmi.example/careers",
            sourceJobId="pdf-1",
        ),
        _row(
            title="Technical Designer",
            company="Netease Games",
            jobLink="https://sg.linkedin.com/jobs/view/technical-designer-at-netease-games-4494324086",
            source="google_sheets_1er2oaxo",
            sourceJobId="li-1",
        ),
        _row(
            title="Senior Gameplay Programmer",
            company="Example Games",
            jobLink="https://example.com/jobs/senior-gameplay-programmer",
            source="static:listing_url:https://example.com/careers",
            sourceJobId="real-1",
        ),
    ]
    kept, observed_clean, stats = sanitize_finalize_rows_with_stats(
        non_job_rows + real_rows, observed_rows=[]
    )
    assert observed_clean == []
    assert stats == {
        "nonJobRowsRemoved": 7,
        "nonJobRowsRemovedByGroup": {
            "cyberagent_event": 1,
            "linktree": 1,
            "linkedin_feed": 1,
            "non_job_pdf": 1,
            "share_links": 1,
            "static_cruft": 1,
            "wolf_haus": 1,
        },
    }
    assert len(kept) == len(real_rows)
    repaired_linktree = next(row for row in kept if row.sourceJobId == "linktree-1")
    assert repaired_linktree.company == "Linktree"
    assert repaired_linktree.title == "Staff Software Engineer, Earn"
    repaired_pdf = next(row for row in kept if row.sourceJobId == "pdf-1")
    assert repaired_pdf.title == "Unity Programmer"

    kept_again, _, stats_again = sanitize_finalize_rows_with_stats(kept, observed_rows=[])
    assert stats_again == {"nonJobRowsRemoved": 0, "nonJobRowsRemovedByGroup": {}}
    assert [row.jobLink for row in kept_again] == [row.jobLink for row in kept]

    plain_kept, plain_observed = sanitize_finalize_rows(non_job_rows + real_rows)
    assert plain_observed is None
    assert len(plain_kept) == len(real_rows)


def test_preserve_previous_run_cleans_and_reports_non_job_rows() -> None:
    base = {
        "city": "Remote",
        "country": "Remote",
        "workType": "Remote",
        "contractType": "Full-time",
        "sector": "Game",
    }
    existing = [
        {
            **base,
            "title": "Webcams",
            "company": "Wolf Haus Games",
            "jobLink": "https://www.pcgamer.com/uk/hardware/streaming/webcams",
            "source": WOLF_SOURCE,
            "sourceJobId": "wolf-1",
        },
        {
            **base,
            "title": "Unity Data Processing Addendum",
            "company": "Unity",
            "jobLink": "https://unity.com/legal/unity-data-processing-addendum-dpa",
            "source": "static:listing_url:https://unity.com/careers",
            "sourceJobId": "unity-1",
        },
        {
            **base,
            "title": "Senior Gameplay Programmer",
            "company": "Example Games",
            "jobLink": "https://example.com/jobs/senior-gameplay-programmer",
            "source": "static:listing_url:https://example.com/careers",
            "sourceJobId": "real-1",
        },
    ]
    with workspace_tmpdir("non-job-preserve-previous") as tmp:
        out = Path(tmp)
        (out / "jobs-unified.json").write_text(json.dumps(existing), encoding="utf-8")
        write_pipeline_rows_sidecar(out / "jobs-unified.json", existing)
        report = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("refresh_source", lambda **_: [])],
            show_progress=False,
            preserve_previous_on_empty=True,
            force_refresh_all=True,
        )
        summary = report["summary"]
        assert summary["preservedPreviousOutput"] is True
        assert summary["nonJobRowsRemoved"] == 2
        assert summary["nonJobRowsRemovedByGroup"] == {
            "wolf_haus": 1,
            "static_cruft": 1,
        }
        kept = read_json(out / "jobs-unified.json", [])
        assert [row["jobLink"] for row in kept] == [
            "https://example.com/jobs/senior-gameplay-programmer"
        ]
