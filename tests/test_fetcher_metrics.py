from src import fetcher_metrics as fm


def test_build_metrics_computes_duplicate_and_history_stats() -> None:
    report = {
        "startedAt": "2026-03-09T10:00:00+00:00",
        "finishedAt": "2026-03-09T10:02:00+00:00",
        "runtime": {
            "timingSummary": {
                "totalDurationMs": 50,
                "medianSourceDurationMs": 25,
                "p95SourceDurationMs": 40,
                "stageTotalsMs": {"fetchAndParse": 35, "canonicalization": 15},
                "stageTop": [{"stage": "fetchAndParse", "durationMs": 35}],
                "adapterTimings": [{"adapter": "static", "durationMs": 40, "sourceCount": 2}],
                "slowestAdapters": [{"adapter": "static", "durationMs": 40, "sourceCount": 2}],
                "highCostLowYieldSources": [{"name": "b", "durationMs": 40, "keptCount": 0}],
            }
        },
        "summary": {
            "inputCount": 10,
            "mergedCount": 2,
            "outputCount": 8,
            "canonicalKept": 8,
            "rawKeptCount": 8,
            "dedupMerged": 2,
        },
        "dedupEvidence": {
            "schemaVersion": 1,
            "mergedCount": 2,
            "riskyMergeExampleCount": 1,
            "topMergedJobs": [{"title": "Senior Engineer"}],
        },
        "sources": [
            {"name": "a", "status": "ok", "durationMs": 10, "keptCount": 8},
            {
                "name": "b",
                "status": "error",
                "durationMs": 40,
                "keptCount": 0,
                "failureBucket": "timeout",
                "browserFallbackRecommended": True,
            },
            {"name": "c", "status": "excluded", "durationMs": 0, "exclusionReason": "cache_skip"},
        ],
        "providerStaticOverlap": {
            "suppressedStaticCount": 1,
            "auditedPairCount": 1,
            "safePairCount": 1,
            "pairs": [
                {
                    "staticSourceName": "static_source::covered",
                    "providerSourceName": "Studio Greenhouse",
                    "auditStatus": "safe",
                }
            ],
        },
        "staticSuppressionPolicy": {
            "eligibleCount": 1,
            "suppressedCount": 1,
            "pausedCount": 0,
            "warningCount": 0,
            "suppressedPairs": [
                {
                    "staticSourceName": "static_source::covered",
                    "providerSourceName": "Studio Greenhouse",
                    "decision": "suppressed",
                    "reason": "prior_audit_safe",
                    "lastAuditStatus": "safe",
                }
            ],
            "pausedPairs": [],
            "warningPairs": [],
        },
    }
    history = [
        {"type": "fetch", "durationMs": 1000, "finishedAt": "2026-03-09T10:02:00+00:00"},
        {"type": "fetch", "durationMs": 3000, "finishedAt": "2026-03-09T09:02:00+00:00"},
        {"type": "discovery", "durationMs": 4000, "finishedAt": "2026-03-09T08:02:00+00:00"},
    ]
    metrics = fm.build_metrics(report, history, window=5)
    latest = metrics["latestRun"]
    assert latest["duplicateRate"] == 0.2
    assert latest["outputYieldRate"] == 0.8
    assert latest["sourceFailureRate"] == 0.3333
    assert latest["failedSources"] == 1
    # Elapsed wall clock from the report timestamps, not the stage total: the stage
    # total is a per-source sum and the normalizer clamps it at 24 h.
    assert latest["durationMs"] == 120_000
    assert latest["wallClockDurationMs"] == 120_000
    assert latest["sourceDurationMs"] == 50
    assert latest["medianSourceDurationMs"] == 25
    assert latest["p95SourceDurationMs"] == 40
    assert latest["stageTop"][0]["stage"] == "fetchAndParse"
    assert latest["rawKeptCount"] == 8
    assert latest["sourceKeptCount"] == 8
    assert latest["seededCanonicalCount"] == 0
    assert latest["finalOutputCount"] == 8
    assert latest["dedupMerged"] == 2
    assert latest["outputBasis"] == "deduplicated"
    assert latest["slowestSources"][0]["name"] == "b"
    assert latest["sourceHealth"]["totalSources"] == 3
    assert latest["sourceHealth"]["browserFallbackRecommendedSources"] == 1
    assert latest["sourceHealth"]["sourcesNeedingAttention"][0]["name"] == "b"
    assert latest["dedupEvidence"]["mergedCount"] == 2
    assert latest["dedupEvidence"]["topMergedJobs"][0]["title"] == "Senior Engineer"
    assert latest["providerStaticOverlap"]["safePairCount"] == 1
    assert latest["providerStaticOverlap"]["pairs"][0]["auditStatus"] == "safe"
    assert latest["staticSuppressionPolicy"]["suppressedCount"] == 1
    assert metrics["history"]["windowRuns"] == 2
    assert metrics["history"]["medianDurationMs"] == 2000


def test_build_metrics_carries_browser_fallback_health_and_demand() -> None:
    report = {
        "startedAt": "2026-11-06T10:53:00+00:00",
        "finishedAt": "2026-11-06T10:53:05+00:00",
        "runtime": {
            "browserFallbackHealth": {
                "ok": False,
                "stage": "launch",
                "error": "BrowserType.launch: Executable doesn't exist at /ms-playwright/chromium-1200",
                "errorType": "Error",
                "durationMs": 281,
                "lastLaunchError": "BrowserType.launch: Executable doesn't exist at /ms-playwright/chromium-1200",
                "lastNavigationError": "",
            },
            "browserFallbackDemand": {
                "attempts": 1,
                "servedEmpty": 1,
                "servedEmptyEnvironment": 1,
                "servedEmptyPage": 0,
            },
        },
        "summary": {},
        "sources": [],
    }

    latest = fm.build_metrics(report, [], window=5)["latestRun"]

    assert latest["browserFallbackHealth"]["stage"] == "launch"
    assert "Executable doesn't exist" in latest["browserFallbackHealth"]["lastLaunchError"]
    assert latest["browserFallbackDemand"]["servedEmptyEnvironment"] == 1
    assert latest["browserFallbackDemand"]["servedEmptyPage"] == 0


def test_build_metrics_reports_wall_clock_when_the_stage_sum_clamps_at_a_day() -> None:
    report = {
        "startedAt": "2026-10-22T00:12:49+00:00",
        "finishedAt": "2026-10-22T08:11:02+00:00",
        "runtime": {"timingSummary": {"totalDurationMs": 86_400_000}},
        "summary": {"inputCount": 0, "mergedCount": 0, "outputCount": 0},
        "sources": [
            {"name": "slow", "status": "ok", "durationMs": 291_864_000, "keptCount": 0},
        ],
    }

    latest = fm.build_metrics(report, [], window=5)["latestRun"]

    assert latest["durationMs"] == 28_693_000
    assert latest["wallClockDurationMs"] == 28_693_000
    assert latest["sourceDurationMs"] == 291_864_000


def test_build_metrics_carries_run_id_and_slowest_kept_counts() -> None:
    report = {
        "runId": "fetch-2026-11-27T08-40-12",
        "startedAt": "2026-11-27T08:40:12+00:00",
        "finishedAt": "2026-11-27T08:43:31+00:00",
        "summary": {"inputCount": 10, "outputCount": 8},
        "sources": [
            {"name": "Ashby Supergiant", "status": "ok", "durationMs": 61_200, "keptCount": 213},
            {"name": "Workday Ubisoft", "status": "ok", "durationMs": 54_800, "keptCount": 4},
        ],
    }

    latest = fm.build_metrics(report, [], window=5)["latestRun"]

    assert latest["runId"] == "fetch-2026-11-27T08-40-12"
    assert latest["slowestSources"][0] == {
        "name": "Ashby Supergiant",
        "durationMs": 61_200,
        "keptCount": 213,
    }
    assert latest["slowestSources"][1]["keptCount"] == 4


def test_build_metrics_carries_the_failure_summary_the_ops_panel_renders() -> None:
    report = {
        "summary": {"failedSources": 4},
        "sources": [
            {
                "name": "static_sources",
                "adapter": "static",
                "status": "ok",
                "details": [
                    {
                        "name": "gamesindustry.biz",
                        "adapter": "static",
                        "status": "error",
                        "error": "time_budget_exceeded after 120 requests",
                        "deadlineKind": "request_cap",
                    }
                ],
            },
            {
                "name": "Personio InnoGames",
                "adapter": "personio",
                "status": "error",
                "error": "HTTP 429 rate limited",
            },
        ],
    }

    summary = fm.build_metrics(report, [], window=5)["failureSummary"]

    # The panel reads this payload field, never the full report, so it must be the
    # summary of the same report the metrics were built from.
    assert summary == fm.summarize_failure_report(report)
    assert summary["topLevelFailedSources"] == 4


def test_summarize_failure_report_reads_string_details_and_task_reports() -> None:
    # Both shapes reach this copy only through the report reader, so keep one direct
    # test for the runs where the JS parity check is unavailable.
    string_details = {
        "sources": [
            {
                "name": "static_sources",
                "adapter": "static",
                "status": "ok",
                "details": [
                    "{'name': 'legacy.example', 'adapter': 'static', 'status': 'error', "
                    "'error': 'source budget exhausted', 'deadlineKind': 'source_budget'}"
                ],
            }
        ]
    }
    task_report = {
        "workItems": [
            {
                "id": "w1",
                "status": "error",
                "error": "HTTP 404 not found",
                "progress": {"targetLabel": "greenhouse"},
            }
        ]
    }

    assert fm.summarize_failure_report(string_details)["deadlineRows"] == [
        {"name": "legacy.example", "kind": "source_budget", "error": "source budget exhausted"}
    ]
    assert fm.summarize_failure_report(task_report)["buckets"] == [
        {"key": "provider_not_found_or_bad_config", "count": 1, "examples": ["w1"]}
    ]


def test_sanitize_source_label_removes_control_chars_and_truncates() -> None:
    raw = "bad\x00source\tname\nwith\rcntl and a very very very very very very very long tail"
    clean = fm.sanitize_source_label(raw, max_len=32)
    assert "\x00" not in clean
    assert "\n" not in clean
    assert "\r" not in clean
    assert len(clean) <= 32


def test_sanitize_source_label_normalizes_static_source_listing_prefix() -> None:
    raw = "static_source::static:listing_url:https://studio.example.com/careers/jobs?utm=x"
    clean = fm.sanitize_source_label(raw)
    assert clean.startswith("static:studio.example.com/careers/jobs")


def test_summarize_source_rows_counts_only_known_statuses_as_successful() -> None:
    summary = fm.summarize_source_rows(
        [
            {"name": "ok_source", "status": "ok"},
            {"name": "running_source", "status": "running"},
            {"name": "blank_source"},
        ]
    )

    assert summary["sourceCount"] == 3
    assert summary["successfulSources"] == 1
    assert summary["failedSources"] == 0
    assert summary["excludedSources"] == 0
    assert summary["sourceFailureRate"] == 0.0
