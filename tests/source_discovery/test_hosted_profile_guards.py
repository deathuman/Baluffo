from __future__ import annotations

import json
from unittest import mock

from src.source_discovery import browser_recovery as browser_recovery_helpers
from src.source_discovery import derived_path_gate, hosted_profile_hosts, settled_guesses

from ._helpers import (
    discovery_config_without_generator_stages,
    discovery_orchestrator,
    override_discovery_runtime,
    sd,
    workspace_tmpdir,
)
from .gamedevmap_test_helpers import gamedevmap_config, validated_static_candidate
from .gamedevmap_test_helpers import (
    write_gamedevmap_audit_artifact as _write_artifact,
)


def _config(**overrides) -> dict[str, object]:
    defaults = {
        "blockedCategories": [],
        "activeAuditTtlMinutes": 360,
        "validatedStaticQueueCap": 500,
        "validatedStaticDomainCap": 8,
    }
    defaults.update(overrides)
    return gamedevmap_config(
        allowed_categories=["Developer"],
        **defaults,
    )


def _browser_row(url: str, studio: str = "Browser Studio") -> dict[str, object]:
    return {
        "name": f"{studio} browser recovery",
        "studio": studio,
        "url": url,
        "sourceDirectoryEntryUrl": "https://www.gamedevmap.com/?query=browser",
        "reasonDetail": "js_shell",
    }


def _read_artifact(path) -> dict:
    payload: dict = json.loads(path.read_text(encoding="utf-8"))
    return payload


def _write_artifact_with_settled_careers(path, *, config: dict, **kwargs) -> None:
    _write_artifact(path, config=config, **kwargs)
    payload = _read_artifact(path)
    settled_row = dict(validated_static_candidate(index=1))
    settled_row["careersUrl"] = "https://studio.example.com/careers"
    settled_row["listing_url"] = "https://studio.example.com/careers"
    settled_row["id"] = "static:listing_url:https://studio.example.com/careers"
    payload["rejectedForActivation"] = [
        {
            "reason": "probe_failed",
            "error": "Client error '404 Not Found' for url 'https://studio.example.com/careers'",
            "candidate": settled_row,
        }
    ]
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def test_hosted_profile_table_matches_profile_platforms_only() -> None:
    for url in (
        "https://arbitrarymetric.itch.io/jobs",
        "https://www.linkedin.com/company/studio/jobs",
        "https://studio.github.io/careers",
        "https://studio.notion.site/openings",
        "https://sites.google.com/view/studio/careers",
        "https://linktr.ee/studio",
        "https://www.artstation.com/studio",
        "https://www.behance.net/studio",
        "https://youtube.com/@studio",
    ):
        assert hosted_profile_hosts.hosted_profile_host(url), url

    for url in (
        "https://boards.greenhouse.io/studio",
        "https://jobs.lever.co/studio",
        "https://studio.workable.com/jobs",
        "https://studio.example.com/careers",
        "https://itchy.example.com/jobs",
    ):
        assert hosted_profile_hosts.hosted_profile_host(url) == "", url


def test_settled_guesses_read_probe_failures_zero_jobs_and_recovery_fetches() -> None:
    artifact = {
        "rejectedForActivation": [
            {
                "reason": "probe_failed",
                "error": "Client error '404 Not Found'",
                "candidate": {"careersUrl": "https://a.example.com/careers"},
            },
            {
                "reason": "probe_failed",
                "error": "429 Too Many Requests",
                "candidate": {"careersUrl": "https://blocked.example.com/jobs"},
            },
        ],
        "zeroJobCandidates": [{"careersUrl": "https://b.example.com/jobs"}],
        "failures": [
            {
                "stage": "gamedevmap_recovery_fetch",
                "url": "https://c.example.com/join-us",
                "error": "410 Gone",
            }
        ],
    }

    settled = settled_guesses.settled_guesses_from_artifact(
        artifact, quarantine_index={"static:listing_url:https://q.example.com/jobs": {}}
    )

    assert settled.url_keys == {
        "a.example.com/careers",
        "b.example.com/jobs",
        "c.example.com/join-us",
        "q.example.com/jobs",
    }
    assert settled_guesses.is_settled_guess(
        {"careersUrl": "https://a.example.com/careers/"}, settled
    )
    assert not settled_guesses.is_settled_guess(
        {"careersUrl": "https://blocked.example.com/jobs"}, settled
    )
    assert not settled_guesses.is_settled_guess(
        {"careersUrl": "https://a.example.com/team"}, settled
    )
    assert settled_guesses.is_settled_guess({"careersUrl": "https://q.example.com/jobs"}, settled)


def test_browser_lane_never_queues_a_hosted_profile_board() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    probe_calls: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/jobs">Jobs</a></html>', "")

    def fake_fetch(url: str, _timeout: int) -> str:
        probe_calls.append(url)
        return ""

    with workspace_tmpdir("gamedevmap-hosted-profile") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://arbitrarymetric.itch.io")],
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=fake_fetch,
        )

    assert output["activeCandidates"] == []
    assert output["summary"]["browserRecoveredActiveCandidates"] == 0
    assert output["browserRecovery"]["hostedProfileSkipped"] >= 1
    assert "https://arbitrarymetric.itch.io/jobs" not in probe_calls
    assert all(
        "itch.io" not in str(row.get("careersUrl") or "")
        for row in output["browserRecoveryCandidates"]
    )


def test_browser_lane_never_reprobes_a_settled_guess() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    probe_calls: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/careers">Careers</a></html>', "")

    def fake_fetch(url: str, _timeout: int) -> str:
        probe_calls.append(url)
        return ""

    with workspace_tmpdir("gamedevmap-settled-guess") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact_with_settled_careers(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://studio.example.com")],
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=fake_fetch,
        )

    assert output["activeCandidates"] == []
    assert output["summary"]["browserRecoveredActiveCandidates"] == 0
    assert output["browserRecovery"]["settledGuessSkipped"] == 1
    assert "https://studio.example.com/careers" not in probe_calls


def test_derived_path_verdict_drops_only_unreachable_answers() -> None:
    base = "https://studio.example.com/careers"

    assert derived_path_gate.derived_path_verdict(
        requested_url=base, final_url=base, status=200
    ).keep
    assert derived_path_gate.derived_path_verdict(requested_url=base, final_url="", status=0).keep
    assert derived_path_gate.derived_path_verdict(
        requested_url=base, final_url=base, status=503
    ).keep
    for status, reason in (
        (404, "not_found"),
        (410, "not_found"),
        (403, "blocked"),
        (429, "blocked"),
        (400, "http_error"),
    ):
        verdict = derived_path_gate.derived_path_verdict(
            requested_url=base, final_url=base, status=status
        )
        assert not verdict.keep
        assert verdict.reason == reason
    moved = derived_path_gate.derived_path_verdict(
        requested_url=base, final_url="https://astralogical.org/careers", status=200
    )
    assert not moved.keep
    assert moved.reason == "cross_host_redirect"


def test_browser_lane_verifies_a_derived_path_before_probing_it() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    probe_calls: list[str] = []
    resolved: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/careers">Careers</a></html>', "")

    def fake_fetch(url: str, _timeout: int) -> str:
        probe_calls.append(url)
        return ""

    def fake_resolver(url: str, **_kwargs) -> tuple[str, int, str]:
        resolved.append(url)
        return url, 404, ""

    with workspace_tmpdir("gamedevmap-derived-path-404") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://studio.example.com")],
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=fake_fetch,
            path_resolver=fake_resolver,
        )

    assert resolved == ["https://studio.example.com/careers"]
    assert "https://studio.example.com/careers" not in probe_calls
    assert output["activeCandidates"] == []
    assert output["browserRecovery"]["derivedPathDropped"] == 1
    assert output["browserRecovery"]["derivedPathVerified"] == 0
    assert output["browserRecovery"]["derivedPathDropReasons"] == {"not_found": 1}
    assert output["browserRecovery"]["derivedPathSettled"] == ["studio.example.com/careers"]


def test_browser_lane_keeps_a_derived_path_that_answers() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    resolved: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/careers">Careers</a></html>', "")

    def fake_resolver(url: str, **_kwargs) -> tuple[str, int, str]:
        resolved.append(url)
        return url, 200, ""

    with workspace_tmpdir("gamedevmap-derived-path-200") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://studio.example.com")],
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            path_resolver=fake_resolver,
        )

    assert resolved == ["https://studio.example.com/careers"]
    assert output["browserRecovery"]["derivedPathVerified"] == 1
    assert output["browserRecovery"]["derivedPathDropped"] == 0
    assert output["browserRecovery"].get("derivedPathSettled") in (None, [])


def test_browser_lane_verifies_the_whole_landing_segment_family() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    resolved: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/open-positions">Open positions</a></html>', "")

    def fake_resolver(url: str, **_kwargs) -> tuple[str, int, str]:
        resolved.append(url)
        return url, 404, ""

    with workspace_tmpdir("gamedevmap-derived-path-family") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://studio.example.com")],
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            path_resolver=fake_resolver,
        )

    assert resolved == ["https://studio.example.com/open-positions"]
    assert output["browserRecovery"]["derivedPathDropped"] == 1
    assert output["browserRecovery"]["derivedPathDropReasons"] == {"not_found": 1}


def test_run_report_publishes_this_runs_wave_counters_not_artifact_totals() -> None:
    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/jobs/rendering-engineer">Rendering Engineer</a></html>', "")

    with workspace_tmpdir("run-local-wave-counters") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = discovery_config_without_generator_stages(gamedevmap=_config()["gamedevmap"])
            config["autoApproveHealthyPendingOnComplete"] = False
            artifact_path = root / "gamedevmap-active-source-dry-run.json"
            _write_artifact(
                artifact_path,
                config=config,
                active_candidates=[],
                browser_candidates=[_browser_row("https://studio.example.com")],
            )
            payload = _read_artifact(artifact_path)
            payload["browserRecovery"] = {
                "hostedProfileSkipped": 5,
                "settledGuessSkipped": 4,
                "derivedPathVerified": 88,
                "derivedPathDropped": 8,
            }
            artifact_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
            with mock.patch.object(
                browser_recovery_helpers,
                "default_browser_fetcher",
                return_value=fake_browser,
            ):
                report = discovery_orchestrator.run_discovery(
                    timeout_s=5,
                    top_n=0,
                    mode="dynamic",
                    include_web_search=False,
                    discovery_config=config,
                    fetcher=lambda _url, _timeout: "",
                )

    drain = report["summary"]["browserQueueDrain"]
    assert drain["status"] == "ran"
    assert drain["hostedProfileSkipped"] == 0
    assert drain["settledGuessSkipped"] == 0
    assert drain["derivedPathVerified"] == 0
    assert drain["derivedPathDropped"] == 0


def test_browser_lane_never_refetches_a_derived_path_it_already_dropped() -> None:
    config = _config(activeAuditBrowserRecoveryConcurrency=1)
    resolved: list[str] = []

    def fake_browser(_url: str, _timeout_s: int) -> tuple[str, str]:
        return ('<html><a href="/careers">Careers</a></html>', "")

    def fake_resolver(url: str, **_kwargs) -> tuple[str, int, str]:
        resolved.append(url)
        return url, 200, ""

    with workspace_tmpdir("gamedevmap-derived-path-settled") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=[_browser_row("https://studio.example.com")],
        )
        payload = _read_artifact(output_path)
        payload["browserRecovery"] = {"derivedPathSettled": ["studio.example.com/careers"]}
        output_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            path_resolver=fake_resolver,
        )

    assert resolved == []
    assert output["browserRecovery"]["settledGuessSkipped"] == 1
    assert output["browserRecovery"]["derivedPathVerified"] == 0
    assert output["activeCandidates"] == []


def test_run_suppresses_a_hosted_profile_static_row_with_its_own_counter() -> None:
    profile_row = dict(validated_static_candidate(index=1))
    profile_row["careersUrl"] = "https://studio.itch.io/jobs"
    profile_row["listing_url"] = "https://studio.itch.io/jobs"
    profile_row["pages"] = ["https://studio.itch.io/jobs"]
    profile_row["id"] = "static:listing_url:https://studio.itch.io/jobs"

    with workspace_tmpdir("hosted-profile-queue-gate") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]) as paths:
            config = discovery_config_without_generator_stages(gamedevmap=_config()["gamedevmap"])
            config["autoApproveHealthyPendingOnComplete"] = False
            _write_artifact(
                root / "gamedevmap-active-source-dry-run.json",
                config=config,
                active_candidates=[profile_row],
                include_default_rejections=False,
            )

            report = discovery_orchestrator.run_discovery(
                timeout_s=5,
                top_n=0,
                mode="dynamic",
                include_web_search=False,
                discovery_config=config,
                fetcher=lambda _url, _timeout: "",
            )
            pending_rows = json.loads(paths.pending_path.read_text(encoding="utf-8"))

    assert (
        int(
            (report["summary"].get("suppressedStaticByReason") or {}).get("hosted_profile_host")
            or 0
        )
        == 1
    )
    assert pending_rows == []
    assert all("itch.io" not in str(row.get("careersUrl") or "") for row in report["candidates"])
