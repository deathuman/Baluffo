from __future__ import annotations

import json

from ._helpers import (
    _gamesmap_next_payload_html,
    discovery_config_module,
    discovery_orchestrator,
    mock,
    override_discovery_runtime,
    sd,
    workspace_tmpdir,
)


def _stage_config(target: str, section: dict[str, object]) -> dict[str, object]:
    return {
        "stageToggles": {
            "curatedSeed": False,
            "sheetDirectory": False,
            "providerPatterns": False,
            "seedCareersScan": False,
            "gamesmap": target == "gamesmap",
            "gameprog": target == "gameprog",
            "gamedevmap": False,
            "webSearch": False,
        },
        "gamesmap": {"enabled": target == "gamesmap"},
        "gameprog": {"enabled": target == "gameprog"},
        target: section,
    }


def test_run_discovery_reports_opt_in_gameprog_directory_audit_summary() -> None:
    with workspace_tmpdir("directory-audit-report-gameprog") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            audit_path = root / "gameprog-audit.json"
            config = _stage_config(
                "gameprog",
                {
                    "enabled": True,
                    "activeAuditPath": str(audit_path),
                    "activeAuditTtlMinutes": 60,
                    "teamsUrl": "https://gameprog.it/teams.json",
                    "websiteOnlyFallback": False,
                    "maxStudios": 1,
                },
            )
            payloads = {
                "https://gameprog.it/teams.json": json.dumps(
                    [{"name": "Quiet Studio", "url": "https://quiet.example.com/", "place": "Rome"}]
                ),
                "https://quiet.example.com/": "<!doctype html><html><body>Studio</body></html>",
            }

            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda url, _timeout: payloads[url],
            )

            summary = report["directoryAuditSummaries"]["gameprog"]
            assert report["summary"]["directoryAudits"]["gameprog"] == summary
            assert summary["cacheHit"] is False
            assert summary["complete"] is True
            assert summary["teamsRows"] == 1
            assert summary["websiteFetchJobs"] == 1
            # The recovery probes could not be read (the fake fetcher only knows the
            # homepage), and each miss is now a published diagnostic row.
            assert summary["recoveryFetchAttempts"] == 6
            assert summary["recoveryFailures"] == 6
            assert summary["failures"] == summary["recoveryFailures"]
            assert summary["artifactSizeBytes"] > 0
            assert summary["timingTotalsMs"]["teamsFetchMs"] >= 0
            assert report["candidates"] == []
            assert json.loads(paths.pending_path.read_text(encoding="utf-8")) == []


def test_run_discovery_reuses_default_gameprog_directory_audit_artifact() -> None:
    with workspace_tmpdir("directory-audit-report-gameprog-cache") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            audit_path = root / "gameprog-audit.json"
            config = _stage_config(
                "gameprog",
                {
                    "enabled": True,
                    "activeAuditPath": str(audit_path),
                    "activeAuditTtlMinutes": 60,
                    "teamsUrl": "https://gameprog.it/teams.json",
                    "maxStudios": 0,
                },
            )

            sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda url, _timeout: "[]" if url.endswith("teams.json") else "",
            )
            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda *_args: (_ for _ in ()).throw(
                    AssertionError("fresh audit artifact should bypass Gameprog network work")
                ),
            )

            summary = report["directoryAuditSummaries"]["gameprog"]
            assert summary["cacheHit"] is True
            assert summary["complete"] is True
            assert summary["artifactSizeBytes"] > 0


def test_run_discovery_report_totals_browser_rescues_from_audit_summaries() -> None:
    from src.source_discovery import gamedevmap_active_dry_run

    with workspace_tmpdir("directory-audit-report-browser-rescued") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            audit_path = root / "gameprog-audit.json"
            config = _stage_config(
                "gameprog",
                {
                    "enabled": True,
                    "activeAuditPath": str(audit_path),
                    "activeAuditTtlMinutes": 60,
                    "teamsUrl": "https://gameprog.it/teams.json",
                    "maxStudios": 0,
                },
            )
            with mock.patch.object(
                gamedevmap_active_dry_run, "LAST_GAMEDEVMAP_AUDIT_REPORT_SUMMARY", {}
            ):
                sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=config,
                    fetcher=lambda url, _timeout: "[]" if url.endswith("teams.json") else "",
                )
                # The browser stage writes its rescue count onto the adapter audit, not onto
                # this run's failure rows, so the next report has to total the audit summaries.
                artifact = json.loads(audit_path.read_text(encoding="utf-8"))
                artifact["summary"]["failuresResolvedByBrowser"] = 3
                audit_path.write_text(json.dumps(artifact), encoding="utf-8")

                report = sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=config,
                    fetcher=lambda *_args: (_ for _ in ()).throw(
                        AssertionError("fresh audit artifact should bypass Gameprog network work")
                    ),
                )

            adapter_summary = report["directoryAuditSummaries"]["gameprog"]
            assert adapter_summary["cacheHit"] is True
            assert adapter_summary["failuresResolvedByBrowser"] == 3
            assert report["summary"]["failuresResolvedByBrowser"] == 3


def test_failures_resolved_by_browser_total_sums_audit_summaries() -> None:
    from src.source_discovery.reporting_progress import failures_resolved_by_browser_total

    assert (
        failures_resolved_by_browser_total(
            directory_audit_summaries={
                "web_search": {"failuresResolvedByBrowser": 2},
                "gameprog": {"failuresResolvedByBrowser": "4"},
                "gamesmap": {},
            },
            gamedevmap_audit_summary={"failuresResolvedByBrowser": 1},
        )
        == 7
    )
    assert (
        failures_resolved_by_browser_total(
            directory_audit_summaries={}, gamedevmap_audit_summary=None
        )
        == 0
    )


def test_run_discovery_reports_gamesmap_directory_audit_cache_hit() -> None:
    with workspace_tmpdir("directory-audit-report-gamesmap") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            audit_path = root / "gamesmap-audit.json"
            config = _stage_config(
                "gamesmap",
                {
                    "enabled": True,
                    "activeAuditPath": str(audit_path),
                    "activeAuditTtlMinutes": 60,
                    "baseUrl": "https://www.gamesmap.de",
                    "indexUrls": ["https://www.gamesmap.de/en"],
                    "websiteOnlyFallback": True,
                    "maxDetailPages": 0,
                    "allowedCategoryTokens": ["developer"],
                    "blockedCategoryTokens": [],
                },
            )
            payloads = {"https://www.gamesmap.de/en": _gamesmap_next_payload_html([])}

            def fake_fetch(url: str, _timeout: int) -> str:
                if url not in payloads:
                    raise RuntimeError(f"unexpected URL: {url}")
                return payloads[url]

            sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=fake_fetch,
            )
            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda *_args: (_ for _ in ()).throw(
                    AssertionError("fresh audit artifact should bypass network work")
                ),
            )

            summary = report["directoryAuditSummaries"]["gamesmap"]
            assert report["summary"]["directoryAudits"]["gamesmap"] == summary
            assert summary["cacheHit"] is True
            assert summary["complete"] is True
            assert summary["indexUrls"] == 1
            assert summary["parsedRows"] == 0
            assert summary["artifactSizeBytes"] > 0
            assert "indexFetchParseMs" in summary["timingTotalsMs"]


def test_run_discovery_gamesmap_enabled_by_default_and_respects_stage_toggle() -> None:
    assert bool(discovery_config_module.DEFAULT_DISCOVERY_CONFIG["gamesmap"].get("enabled")) is True

    with workspace_tmpdir("directory-audit-report-gamesmap-toggle") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = {
                "stageToggles": {
                    "curatedSeed": False,
                    "sheetDirectory": False,
                    "providerPatterns": False,
                    "seedCareersScan": False,
                    "gamesmap": False,
                    "gameprog": False,
                    "gamedevmap": False,
                    "webSearch": False,
                },
                "gamesmap": {"enabled": True},
                "gameprog": {"enabled": False},
                "gamedevmap": {"enabled": False},
            }

            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda *_args: (_ for _ in ()).throw(
                    AssertionError("toggle-disabled Gamesmap adapter should not fetch")
                ),
            )

            assert report["directoryAuditSummaries"] == {}
            assert report["summary"]["directoryAudits"] == {}


def test_run_discovery_gameprog_uses_audit_metadata() -> None:
    with workspace_tmpdir("directory-audit-report-gameprog") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = _stage_config(
                "gameprog",
                {
                    "enabled": True,
                    "activeAuditPath": str(root / "gameprog-audit.json"),
                    "activeAuditTtlMinutes": 60,
                    "teamsUrl": "https://gameprog.it/teams.json",
                    "maxStudios": 0,
                },
            )

            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda url, _timeout: "[]" if url.endswith("teams.json") else "",
            )

            summary = report["directoryAuditSummaries"]["gameprog"]
            assert report["summary"]["directoryAudits"]["gameprog"] == summary
            assert summary["cacheHit"] is False
            assert summary["complete"] is True


def test_run_discovery_configured_sheet_directory_reports_audit_summary_and_reuses_cache() -> None:
    with workspace_tmpdir("directory-audit-report-sheet-default") as root:
        with override_discovery_runtime(
            root,
            studio_seeds=[],
            static_candidates=[],
        ) as paths:
            sheet_url = sd.sheet_directory_candidate_urls("sheet_test", "1")[0]
            audit_path = root / "sheet-audit.json"
            config = {
                "stageToggles": {
                    "curatedSeed": False,
                    "sheetDirectory": True,
                    "providerPatterns": False,
                    "seedCareersScan": False,
                    "gamesmap": False,
                    "gameprog": False,
                    "gamedevmap": False,
                    "webSearch": False,
                },
                "sheetDirectory": {
                    "sheetId": "sheet_test",
                    "gid": "1",
                    "activeAuditPath": str(audit_path),
                    "activeAuditTtlMinutes": 60,
                },
                "gamesmap": {"enabled": False},
                "gameprog": {"enabled": False},
                "gamedevmap": {"enabled": False},
            }
            provider_api = (
                "https://boards-api.greenhouse.io/v1/boards/examplestudio/jobs?content=true"
            )
            payloads = {
                sheet_url: """x,x,x,x
x,Studio,Hiring Location,Roles open,Link
x,Example Studio,Remote,yes,https://boards.greenhouse.io/examplestudio
""",
                provider_api: json.dumps({"jobs": [{}, {}]}),
            }

            first_report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda url, _timeout: payloads[url],
            )

            first_summary = first_report["directoryAuditSummaries"]["sheet_directory"]
            assert first_report["summary"]["directoryAudits"]["sheet_directory"] == first_summary
            assert first_summary["cacheHit"] is False
            assert first_summary["complete"] is True
            assert first_summary["rawRows"] == 1
            assert first_summary["providerCandidates"] == 1
            assert audit_path.exists()
            assert int(first_report["summary"].get("queuedCandidateCount") or 0) == 1

            def fetch_without_sheet(url: str, _timeout: int) -> str:
                if url == provider_api:
                    return payloads[provider_api]
                raise AssertionError("fresh sheet audit artifact should bypass CSV fetch")

            second_report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=fetch_without_sheet,
            )

            second_summary = second_report["directoryAuditSummaries"]["sheet_directory"]
            assert second_summary["cacheHit"] is True
            assert second_summary["complete"] is True
            queued = json.loads(paths.discovery_candidates_path.read_text(encoding="utf-8"))
            assert all(str(row.get("discoveryMethod") or "") == "sheet_directory" for row in queued)


def test_run_discovery_configured_sheet_parse_failure_is_visible_with_reason() -> None:
    with workspace_tmpdir("directory-audit-report-sheet-parse-failure") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = {
                "stageToggles": {
                    "curatedSeed": False,
                    "sheetDirectory": True,
                    "providerPatterns": False,
                    "seedCareersScan": False,
                    "gamesmap": False,
                    "gameprog": False,
                    "gamedevmap": False,
                    "webSearch": False,
                },
                "sheetDirectory": {
                    "sheetId": "sheet_test",
                    "gid": "1",
                    "activeAuditPath": str(root / "sheet-audit.json"),
                    "activeAuditRecoveryEnabled": False,
                },
                "gamesmap": {"enabled": False},
                "gameprog": {"enabled": False},
                "gamedevmap": {"enabled": False},
            }

            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda _url, _timeout: "Column A,Column B\nx,y\n",
            )

            audit_summary = report["directoryAuditSummaries"]["sheet_directory"]
            assert audit_summary["rawRows"] == 0
            assert audit_summary["parseFailures"] == 1
            sheet_summary = report["sheetDirectorySummary"]
            assert sheet_summary["parseFailed"] is True
            assert sheet_summary["failureCount"] == 1
            assert sheet_summary["failureReason"] == "no rows parsed (check sheet header/columns)"
            sheet_failures = [
                failure
                for failure in report["failures"]
                if failure.get("adapter") == "sheet_directory"
            ]
            assert len(sheet_failures) == 1
            assert sheet_failures[0]["stage"] == "directory_parse"
            assert sheet_failures[0]["error"] == "no rows parsed (check sheet header/columns)"


def test_run_discovery_ignores_retired_dead_sheet_directory_config() -> None:
    from src.bridge.source_registry_sheet_cleanup import DEAD_SHEET_ID

    with workspace_tmpdir("directory-audit-report-dead-sheet") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = {
                "stageToggles": {
                    "curatedSeed": False,
                    "sheetDirectory": True,
                    "providerPatterns": False,
                    "seedCareersScan": False,
                    "gamesmap": False,
                    "gameprog": False,
                    "gamedevmap": False,
                    "webSearch": False,
                },
                "sheetDirectory": {
                    "sheetId": DEAD_SHEET_ID,
                    "gid": "567781753",
                    "activeAuditPath": str(root / "sheet-audit.json"),
                },
                "gamesmap": {"enabled": False},
                "gameprog": {"enabled": False},
                "gamedevmap": {"enabled": False},
            }

            report = sd.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda *_args: (_ for _ in ()).throw(
                    AssertionError("retired dead sheet must not be fetched")
                ),
            )

            assert "sheet_directory" not in report["directoryAuditSummaries"]
            assert report["summary"]["generatedCountByStage"].get("sheet_directory", 0) == 0


def test_run_discovery_sheet_directory_uses_audit_path() -> None:
    with workspace_tmpdir("directory-audit-report-sheet") as root:
        with override_discovery_runtime(
            root,
            studio_seeds=[],
            static_candidates=[],
        ) as paths:
            config = {
                "stageToggles": {
                    "curatedSeed": False,
                    "sheetDirectory": True,
                    "providerPatterns": False,
                    "seedCareersScan": False,
                    "gamesmap": False,
                    "gameprog": False,
                    "gamedevmap": False,
                    "webSearch": False,
                },
                "sheetDirectory": {
                    "sheetId": "sheet_test",
                    "gid": "1",
                    "activeAuditPath": str(root / "sheet-audit.json"),
                },
                "gamesmap": {"enabled": False},
                "gameprog": {"enabled": False},
                "gamedevmap": {"enabled": False},
            }
            sheet_url = sd.sheet_directory_candidate_urls("sheet_test", "1")[0]
            provider_api = (
                "https://boards-api.greenhouse.io/v1/boards/examplestudio/jobs?content=true"
            )
            payloads = {
                sheet_url: """x,x,x,x
x,Studio,Hiring Location,Roles open,Link
x,Example Studio,Remote,yes,https://boards.greenhouse.io/examplestudio
""",
                provider_api: json.dumps({"jobs": [{}, {}]}),
            }

            with mock.patch.object(
                discovery_orchestrator,
                "discover_sheet_directory_candidates",
                side_effect=AssertionError("sheet directory should use audit path"),
            ) as direct_scan:
                report = sd.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=config,
                    fetcher=lambda url, _timeout: payloads[url],
                )

            direct_scan.assert_not_called()
            assert report["directoryAuditSummaries"]["sheet_directory"]["cacheHit"] is False
            assert report["summary"]["directoryAudits"]["sheet_directory"]["complete"] is True
            queued = json.loads(paths.discovery_candidates_path.read_text(encoding="utf-8"))
            assert len(queued) == 1
            assert str(queued[0].get("discoveryMethod") or "") == "sheet_directory"
