from pathlib import Path

from src import jobs_fetcher as jf
from src.jobs.models import CanonicalJob
from src.shared.json_io import read_json
from tests.helpers.temp_paths import workspace_tmpdir


def test_fetch_closes_available_lifecycle_row_merged_away_by_dedupe() -> None:
    base = CanonicalJob.from_mapping(
        {
            "dedupKey": "job-1",
            "title": "Lifecycle Engineer",
            "company": "Evidence Studio",
            "city": "Remote",
            "country": "Remote",
            "jobLink": "https://example.com/jobs/lifecycle-a",
            "source": "dedupe_source",
            "sourceJobId": "life-1",
            "postedAt": "2026-03-01T00:00:00+00:00",
        }
    ).to_dict()
    merged_away = {
        **base,
        "source": "dedupe_source_alt",
        "sourceJobId": "life-2",
        "jobLink": "https://example.com/jobs/lifecycle-b",
    }

    def duplicate_loader(**_: object):
        return [base, merged_away]

    previous_default_loaders = jf.default_source_loaders
    try:
        with workspace_tmpdir("jobs-fetcher-dedupe-missing-feed") as tmp:
            out = Path(tmp)
            jf.default_source_loaders = lambda: [("dedupe_source", duplicate_loader)]
            jf.run_pipeline(
                output_dir=out, preserve_previous_on_empty=False, force_refresh_all=True
            )
            feed = read_json(out / "jobs-unified.json", [])
            lifecycle = read_json(out / "jobs-lifecycle-state.json", {})["jobs"]
            feed_ids = {str(row.get("availabilityId") or "") for row in feed}
            available_ids = {
                str(entry.get("availabilityId") or "")
                for entry in lifecycle.values()
                if str(entry.get("availabilityStatus") or "available") == "available"
            }
            assert len(feed) == 1
            assert len(lifecycle) == 2
            assert available_ids <= feed_ids
            closed = [
                entry
                for entry in lifecycle.values()
                if entry.get("availabilityStatus") == "unavailable"
            ]
            assert len(closed) == 1
            assert closed[0]["availabilityEvidence"]["kind"] == "source_absent"
            sweep = read_json(out / "jobs-availability-sweep-plan.json", {})
            planned_ids = {
                str(item.get("availabilityId") or "")
                for item in sweep.get("items") or sweep.get("rows") or []
            }
            assert closed[0]["availabilityId"] not in planned_ids
    finally:
        jf.default_source_loaders = previous_default_loaders
