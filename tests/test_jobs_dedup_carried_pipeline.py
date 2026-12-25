import json
from pathlib import Path
from unittest import mock

from src import jobs_fetcher as jf
from src.jobs.dedup import deduplicate_jobs
from src.pipeline_io import write_pipeline_rows_sidecar
from src.shared.json_io import read_json
from tests.helpers.temp_paths import workspace_tmpdir


def test_seeded_existing_output_marks_dedup_bundle_collisions_as_carried() -> None:
    existing = [
        {
            "title": "Senior Engineer",
            "company": "Studio One",
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "jobLink": "https://example.com/jobs/1",
            "sector": "Game",
            "source": "greenhouse:slug:studio-one",
            "sourceJobId": "gh-1",
            "sourceBundleCount": 2,
            "sourceBundle": [
                {
                    "source": "greenhouse:slug:studio-one",
                    "sourceJobId": "gh-1",
                    "jobLink": "https://example.com/jobs/1",
                    "adapter": "greenhouse",
                },
                {
                    "source": "google_sheets",
                    "sourceJobId": "sheet-gh-1",
                    "jobLink": "https://example.com/jobs/1",
                    "adapter": "sheets",
                },
            ],
        }
    ]

    with workspace_tmpdir("jobs-fetcher-carried-dedup-evidence") as tmp:
        out = Path(tmp)
        (out / "jobs-unified.json").write_text(json.dumps(existing), encoding="utf-8")
        write_pipeline_rows_sidecar(out / "jobs-unified.json", existing)
        with mock.patch.dict(
            "os.environ", {"BALUFFO_FETCH_SEED_EXISTING_OUTPUT": "1"}, clear=False
        ):
            report = jf.run_pipeline(
                output_dir=out,
                source_loaders=[("refresh_source", lambda **_: [])],
                show_progress=False,
                preserve_previous_on_empty=False,
                force_refresh_all=True,
            )

        evidence = report["dedupEvidence"]
        assert evidence["currentRunSourceBundleCollisionCount"] == 0
        assert evidence["carriedSourceBundleCollisionCount"] == 1
        assert evidence["dedupAuditGate"]["carriedCollisionLikelyHistoricalCount"] == 1
        assert evidence["dedupAuditGate"]["currentRunHighRiskReviewQueueCount"] == 0


def test_seeded_existing_output_reports_carried_source_bundle_provenance_mismatch() -> None:
    common = {
        "city": "Remote",
        "country": "Remote",
        "workType": "Remote",
        "contractType": "Full-time",
        "sector": "Game",
        "source": "greenhouse:slug:studio-one",
    }
    existing = [
        {
            **common,
            "title": "Level Designer",
            "company": "Studio One",
            "jobLink": "https://example.com/jobs/1",
            "sourceJobId": "gh-1",
            "sourceBundleCount": 1,
            "sourceBundle": [
                {
                    "source": "google_sheets_1er2oaxo",
                    "sourceJobId": "sheet-2",
                    "jobLink": "https://example.com/jobs/2",
                    "adapter": "google_sheets",
                }
            ],
        },
        {
            **common,
            "title": "Senior Engineer",
            "company": "Studio Two",
            "jobLink": "https://example.com/jobs/2",
            "sourceJobId": "gh-2",
            "sourceBundleCount": 0,
            "sourceBundle": [],
        },
    ]

    with workspace_tmpdir("jobs-fetcher-carried-provenance-evidence") as tmp:
        out = Path(tmp)
        (out / "jobs-unified.json").write_text(json.dumps(existing), encoding="utf-8")
        write_pipeline_rows_sidecar(out / "jobs-unified.json", existing)
        with mock.patch.dict(
            "os.environ", {"BALUFFO_FETCH_SEED_EXISTING_OUTPUT": "1"}, clear=False
        ):
            report = jf.run_pipeline(
                output_dir=out,
                source_loaders=[("refresh_source", lambda **_: [])],
                show_progress=False,
                preserve_previous_on_empty=False,
                force_refresh_all=True,
            )

        evidence = report["dedupEvidence"]
        assert evidence["carriedSourceBundleProvenanceMismatchCount"] == 1
        assert evidence["carriedSourceBundleProvenanceMismatchMovableCount"] == 1
        assert (
            evidence["carriedSourceBundleProvenanceMismatchExamples"][0]["targetJobLink"]
            == "https://example.com/jobs/2"
        )
        gate = evidence["dedupAuditGate"]
        assert gate["carriedSourceBundleProvenanceMismatchCount"] == 1
        assert "carried_source_bundle_provenance_mismatch_present" in gate["warnings"]


def test_location_guardrail_runs_before_dedupe_for_seeded_rows() -> None:
    existing = [
        {
            "title": "Senior Gameplay Programmer",
            "company": "Example Studio",
            "city": "Unity",
            "country": "",
            "locations": [
                {"city": "Unity", "country": ""},
                {"city": "Cebu", "country": "PH"},
            ],
            "locationSummary": "Unity | Cebu, PH",
            "workType": "Onsite",
            "contractType": "Full-time",
            "jobLink": "https://example.com/jobs/a",
            "sector": "Game",
            "source": "static_source::example",
            "sourceJobId": "s1",
        },
        {
            "title": "Senior Gameplay Programmer",
            "company": "Example Studio",
            "city": "Cebu",
            "country": "PH",
            "locations": [{"city": "Cebu", "country": "PH"}],
            "locationSummary": "Cebu, PH",
            "workType": "Onsite",
            "contractType": "Full-time",
            "jobLink": "https://example.com/jobs/b",
            "sector": "Game",
            "source": "static_source::example",
            "sourceJobId": "s2",
        },
    ]

    with workspace_tmpdir("jobs-fetcher-location-before-dedupe") as tmp:
        out = Path(tmp)
        (out / "jobs-unified.json").write_text(json.dumps(existing), encoding="utf-8")
        write_pipeline_rows_sidecar(out / "jobs-unified.json", existing)
        with mock.patch.dict(
            "os.environ", {"BALUFFO_FETCH_SEED_EXISTING_OUTPUT": "1"}, clear=False
        ):
            report = jf.run_pipeline(
                output_dir=out,
                source_loaders=[("refresh_source", lambda **_: [])],
                show_progress=False,
                preserve_previous_on_empty=False,
                force_refresh_all=True,
            )

        published = read_json(out / "jobs-unified.json", [])
        assert len(published) == 1
        assert (published[0]["city"], published[0]["country"]) == ("Cebu", "PH")
        assert report["locationQualityAudit"]["invalidLocationFieldCount"] > 0


def test_deduplicate_jobs_preserves_remote_summary_with_country_only_location() -> None:
    row = {
        "title": "Senior Gameplay Programmer",
        "company": "Example Studio",
        "city": "",
        "country": "FR",
        "locations": [{"city": "", "country": "FR"}],
        "locationSummary": "Remote, FR",
        "workType": "Remote",
        "contractType": "Full-time",
        "jobLink": "https://example.com/jobs/remote-fr",
        "sector": "Game",
        "source": "static_source::example",
        "sourceJobId": "remote-fr",
    }

    deduped, _stats = deduplicate_jobs([row])

    assert len(deduped) == 1
    assert deduped[0].to_dict()["locationSummary"] == "Remote, FR"


def test_empty_run_names_the_run_that_published_the_preserved_feed() -> None:
    existing = [
        {
            "title": "Senior Engineer",
            "company": "Studio One",
            "city": "Remote",
            "country": "Remote",
            "workType": "Remote",
            "contractType": "Full-time",
            "sector": "Game",
            "source": "greenhouse:slug:studio-one",
            "sourceJobId": "gh-1",
            "jobLink": "https://example.com/jobs/1",
        }
    ]

    with workspace_tmpdir("jobs-fetcher-preserved-identity") as tmp:
        out = Path(tmp)
        (out / "jobs-unified.json").write_text(json.dumps(existing), encoding="utf-8")
        write_pipeline_rows_sidecar(out / "jobs-unified.json", existing)
        (out / "jobs-fetch-report.json").write_text(
            json.dumps(
                {
                    "runId": "fetch_original",
                    "startedAt": "2026-06-20T09:00:00+00:00",
                    "finishedAt": "2026-06-20T09:05:00+00:00",
                    "status": "ok",
                }
            ),
            encoding="utf-8",
        )
        (out / "jobs-fetch-report-summary.json").write_text(
            json.dumps(
                {
                    "runId": "fetch_original",
                    "status": "ok",
                    "startedAt": "2026-06-20T09:00:00+00:00",
                    "finishedAt": "2026-06-20T09:05:00+00:00",
                    "summary": {},
                }
            ),
            encoding="utf-8",
        )

        report = jf.run_pipeline(
            output_dir=out,
            source_loaders=[("empty_source", lambda **_: [])],
            show_progress=False,
            # Fresh run, not a seeded incremental one: nothing is fetched, so
            # the previous feed must be preserved and its publisher named.
            force_refresh_all=True,
        )

        summary = report["summary"]
        assert summary["preservedPreviousOutput"] is True
        assert summary["preservedRunId"] == "fetch_original"
        assert summary["preservedRunStartedAt"] == "2026-06-20T09:00:00+00:00"
        assert summary["preservedRunFinishedAt"] == "2026-06-20T09:05:00+00:00"

        sidecar = json.loads((out / "jobs-fetch-report-summary.json").read_text(encoding="utf-8"))
        assert sidecar["summary"]["preservedPreviousOutput"] is True
        assert sidecar["summary"]["preservedRunId"] == "fetch_original"
