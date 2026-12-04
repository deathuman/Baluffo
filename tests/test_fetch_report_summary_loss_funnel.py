"""The bounded fetch-report sidecar carries the loss funnel and preserve state.

The terminal line reads the full report summary, but Admin's hot views read the
compact ``jobs-fetch-report-summary.json`` sidecar; both must name the same
fetched/dropped/excluded/skipped funnel and the run whose output was preserved.
"""

from __future__ import annotations

from src.bridge.fetch_report_summary import compact_fetch_report_summary_payload


def test_compact_summary_preserves_the_loss_funnel_and_preserved_run_keys() -> None:
    compact = compact_fetch_report_summary_payload(
        {
            "summary": {
                "rawFetched": 120,
                "canonicalDropped": 33,
                "excludedSources": 5,
                "skippedSources": 3,
                "cacheSkippedCount": 2,
                "revalidatedCount": 1,
                "notModifiedCount": 4,
                "preservedPreviousOutput": True,
                "preservedRunId": "fetch_original",
                "preservedRunStartedAt": "2026-12-01T09:00:00+00:00",
                "preservedRunFinishedAt": "2026-12-01T09:05:00+00:00",
            }
        },
        detail_level="summary",
    )

    assert compact["summary"] == {
        "rawFetched": 120,
        "canonicalDropped": 33,
        "excludedSources": 5,
        "skippedSources": 3,
        "cacheSkippedCount": 2,
        "revalidatedCount": 1,
        "notModifiedCount": 4,
        "preservedPreviousOutput": True,
        "preservedRunId": "fetch_original",
        "preservedRunStartedAt": "2026-12-01T09:00:00+00:00",
        "preservedRunFinishedAt": "2026-12-01T09:05:00+00:00",
        "sourceCount": 0,
    }
