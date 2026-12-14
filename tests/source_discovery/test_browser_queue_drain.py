from __future__ import annotations

from typing import Any
from unittest import mock

from src import source_discovery as sd
from src.source_discovery import browser_queue_drain as drain_module
from src.source_discovery import browser_recovery as browser_recovery_helpers
from src.source_discovery import orchestrator as discovery_orchestrator

from ._helpers import (
    discovery_config_without_generator_stages,
    override_discovery_runtime,
    workspace_tmpdir,
)
from .gamedevmap_test_helpers import (
    gamedevmap_config,
)
from .gamedevmap_test_helpers import (
    write_gamedevmap_audit_artifact as _write_artifact,
)

JOB_PAGE = '<html><a href="/jobs/rendering-engineer">Rendering Engineer</a></html>'


def _config(**overrides: Any) -> dict[str, Any]:
    defaults = {
        "blockedCategories": [],
        "activeAuditTtlMinutes": 360,
        "validatedStaticQueueCap": 500,
        "validatedStaticDomainCap": 8,
    }
    defaults.update(overrides)
    return gamedevmap_config(allowed_categories=["Developer"], **defaults)


def _policy(**overrides: Any) -> drain_module.BrowserQueueDrainPolicy:
    values = {
        "per_run": 100,
        "timeout_seconds": 15,
        "concurrency": 2,
        "batch_size": 20,
        "max_consecutive_failures": 5,
        "wall_clock_seconds": 120,
    }
    values.update(overrides)
    return drain_module.BrowserQueueDrainPolicy(**values)


def _queue_rows(count: int) -> list[dict[str, Any]]:
    return [
        {
            "name": f"Studio {index} browser recovery",
            "studio": f"Studio {index}",
            "url": f"https://studio-{index}.example.com",
            "reasonDetail": "js_shell",
        }
        for index in range(count)
    ]


class _FakeQueue:
    """A saved queue plus the lane behaviour, shared across drain calls."""

    def __init__(self, rows: list[dict[str, Any]], *, failing: set[str] | None = None):
        self.rows = rows
        self.failing = set(failing or set())
        self.done: set[str] = set()
        self.chunk_sizes: list[int] = []
        self.probe_results: list[tuple[Any, ...]] = []

    def pending(self) -> list[dict[str, Any]]:
        return [row for row in self.rows if row["url"] not in self.done]

    def run_chunk(self, size: int) -> drain_module.BrowserQueueDrainChunk:
        picked = self.pending()[:size]
        self.chunk_sizes.append(len(picked))
        self.done.update(row["url"] for row in picked)
        fetch_results = [
            (
                row,
                "" if row["url"] in self.failing else "<html>jobs</html>",
                "browser timeout" if row["url"] in self.failing else "",
                10,
            )
            for row in picked
        ]
        return drain_module.BrowserQueueDrainChunk(
            selected=picked,
            fetch_results=fetch_results,
            probe_results=self.probe_results,
        )


def test_policy_defaults_and_the_zero_off_switch() -> None:
    defaults = drain_module.resolve_browser_queue_drain_policy({})
    assert defaults.per_run == 100
    assert defaults.max_consecutive_failures == 5
    assert defaults.wall_clock_seconds == 120
    assert defaults.enabled is True

    disabled = drain_module.resolve_browser_queue_drain_policy({"browserQueueDrainPerRun": 0})
    assert disabled.per_run == 0
    assert disabled.enabled is False

    clamped = drain_module.resolve_browser_queue_drain_policy(
        {
            "browserQueueDrainPerRun": -5,
            "browserQueueDrainTimeoutSeconds": "bad",
            "browserQueueDrainConcurrency": 0,
        }
    )
    assert clamped.per_run == 0
    assert clamped.timeout_seconds == 15
    assert clamped.concurrency == 1


def test_drain_respects_the_per_run_cap() -> None:
    queue = _FakeQueue(_queue_rows(10))

    result = drain_module.drain_browser_queue(
        queue="gamedevmap",
        policy=_policy(per_run=3, batch_size=2),
        run_chunk=queue.run_chunk,
    )

    assert result.status == "ran"
    assert result.processed == 3
    assert result.stop_reason == drain_module.DRAIN_STOP_PER_RUN_CAP
    assert queue.chunk_sizes == [2, 1]
    assert len(queue.done) == 3


def test_drain_advances_the_saved_queue_between_runs() -> None:
    queue = _FakeQueue(_queue_rows(5))

    first = drain_module.drain_browser_queue(
        queue="gamedevmap", policy=_policy(per_run=2), run_chunk=queue.run_chunk
    )
    second = drain_module.drain_browser_queue(
        queue="gamedevmap", policy=_policy(per_run=2), run_chunk=queue.run_chunk
    )

    assert first.processed == 2
    assert second.processed == 2
    assert queue.done == {
        "https://studio-0.example.com",
        "https://studio-1.example.com",
        "https://studio-2.example.com",
        "https://studio-3.example.com",
    }


def test_drain_stops_after_consecutive_page_failures_without_retrying() -> None:
    rows = _queue_rows(6)
    queue = _FakeQueue(rows, failing={row["url"] for row in rows})

    result = drain_module.drain_browser_queue(
        queue="gamedevmap",
        policy=_policy(per_run=10, batch_size=2, max_consecutive_failures=2),
        run_chunk=queue.run_chunk,
    )

    assert result.processed == 2
    assert result.fetch_failures == 2
    assert result.stop_reason == drain_module.DRAIN_STOP_CONSECUTIVE_FAILURES
    # The bound ends the drain; the failed rows are not put back into the loop.
    assert queue.chunk_sizes == [2]
    assert len(queue.done) == 2


def test_drain_stops_on_the_wall_clock_budget() -> None:
    queue = _FakeQueue(_queue_rows(5))
    ticks = iter([0.0] + [500.0] * 10)

    result = drain_module.drain_browser_queue(
        queue="gamedevmap",
        policy=_policy(per_run=5, wall_clock_seconds=120),
        run_chunk=queue.run_chunk,
        now=lambda: next(ticks),
    )

    assert result.status == "ran"
    assert result.processed == 0
    assert result.stop_reason == drain_module.DRAIN_STOP_WALL_CLOCK
    assert queue.chunk_sizes == []


def test_drain_does_not_start_a_chunk_it_cannot_fit() -> None:
    queue = _FakeQueue(_queue_rows(5))
    ticks = iter([0.0, 95.0, 100.0, 110.0])

    result = drain_module.drain_browser_queue(
        queue="gamedevmap",
        policy=_policy(per_run=5, wall_clock_seconds=120, timeout_seconds=15),
        run_chunk=queue.run_chunk,
        now=lambda: next(ticks),
    )

    assert result.processed == 0
    assert result.stop_reason == drain_module.DRAIN_STOP_WALL_CLOCK
    assert queue.chunk_sizes == []


def test_drain_does_not_claim_rows_the_lane_did_not_report() -> None:
    rows = _queue_rows(2)

    def run_chunk(_size: int) -> drain_module.BrowserQueueDrainChunk:
        return drain_module.BrowserQueueDrainChunk(
            selected=list(rows),
            fetch_results=[(rows[0], "<html>jobs</html>", "", 10)],
        )

    result = drain_module.drain_browser_queue(
        queue="gamedevmap", policy=_policy(per_run=5), run_chunk=run_chunk
    )

    assert result.processed == 1
    assert result.stop_reason == drain_module.DRAIN_STOP_NO_PROGRESS


def test_drain_reports_the_probe_failing_share() -> None:
    queue = _FakeQueue(_queue_rows(1))
    queue.probe_results = [
        ({"adapter": "static"}, True, 3, "", 10),
        ({"adapter": "static"}, True, 1, "", 10),
        ({"adapter": "static"}, False, 0, "tls failed", 10),
        ({"adapter": "static"}, False, 0, "timeout", 10),
    ]

    result = drain_module.drain_browser_queue(
        queue="gamedevmap", policy=_policy(per_run=1), run_chunk=queue.run_chunk
    )

    assert result.probe_candidates == 4
    assert result.probe_failures == 2
    assert result.failing_share == 0.5

    empty = drain_module.BrowserQueueDrainResult(queue="gamedevmap")
    assert empty.failing_share == 0.0


def test_disabled_policy_never_touches_the_queue() -> None:
    queue = _FakeQueue(_queue_rows(3))

    result = drain_module.drain_browser_queue(
        queue="gamedevmap", policy=_policy(per_run=0), run_chunk=queue.run_chunk
    )

    assert result.status == "disabled"
    assert result.processed == 0
    assert queue.chunk_sizes == []


def test_max_rows_bounds_one_wave_and_the_next_wave_continues() -> None:
    browser_candidates = _queue_rows(2)
    calls: list[str] = []

    def fake_browser(url: str, _timeout_s: int) -> tuple[str, str]:
        calls.append(url)
        return JOB_PAGE, ""

    with workspace_tmpdir("gamedevmap-browser-queue-waves") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        config = _config(activeAuditBrowserRecoveryLimit=0)
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=browser_candidates,
        )

        first = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            max_rows=1,
        )
        second = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            max_rows=1,
        )

    assert calls == [browser_candidates[0]["url"], browser_candidates[1]["url"]]
    assert first["browserRecovery"]["processedCount"] == 1
    assert second["browserRecovery"]["processedCount"] == 2


def test_rendered_page_without_jobs_adds_no_board() -> None:
    browser_candidates = _queue_rows(1)
    calls: list[str] = []

    def fake_browser(url: str, _timeout_s: int) -> tuple[str, str]:
        calls.append(url)
        return "<html><body><p>Welcome to the studio</p></body></html>", ""

    with workspace_tmpdir("gamedevmap-browser-queue-no-jobs") as root:
        output_path = root / "gamedevmap-active-source-dry-run.json"
        config = _config(activeAuditBrowserRecoveryLimit=1)
        _write_artifact(
            output_path,
            config=config,
            active_candidates=[],
            browser_candidates=browser_candidates,
        )
        output = sd.run_gamedevmap_browser_recovery(
            timeout_s=5,
            config=config,
            output_path=output_path,
            browser_fetcher=fake_browser,
            fetcher=lambda _url, _timeout: "",
            max_rows=1,
        )

    assert calls == [browser_candidates[0]["url"]]
    assert output["browserRecovery"]["processedCount"] == 1
    assert output["activeCandidates"] == []
    assert output["summary"]["browserRecoveredActiveCandidates"] == 0


def test_normal_run_drains_the_saved_browser_queue_without_any_flag() -> None:
    """Regression: this case used to be skipped because the CLI flag was off."""
    calls: list[str] = []

    def fake_browser(url: str, _timeout_s: int) -> tuple[str, str]:
        calls.append(url)
        return JOB_PAGE, ""

    with workspace_tmpdir("browser-queue-drain-normal-run") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = discovery_config_without_generator_stages(gamedevmap=_config()["gamedevmap"])
            config["autoApproveHealthyPendingOnComplete"] = False
            _write_artifact(
                root / "gamedevmap-active-source-dry-run.json",
                config=config,
                active_candidates=[],
                browser_candidates=_queue_rows(1),
            )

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
    assert drain["processed"] == 1
    assert drain["pagesRendered"] == 1
    assert drain["boardsFound"] == 1
    assert calls == ["https://studio-0.example.com"]

    queued = [row for row in report["candidates"] if bool(row.get("gamedevmapBrowserRecovery"))]
    assert len(queued) == 1
    assert queued[0]["prevalidatedDiscovery"] is True
    # The artifact's own stage, exactly as the normal GameDevMap stage labels it.
    assert queued[0]["discoveryStage"] == "generic_static"
    assert not bool(queued[0].get("deferred"))


def test_zero_turns_the_drain_off_in_a_normal_run() -> None:
    calls: list[str] = []

    def fake_browser(url: str, _timeout_s: int) -> tuple[str, str]:
        calls.append(url)
        return JOB_PAGE, ""

    with workspace_tmpdir("browser-queue-drain-disabled") as root:
        with override_discovery_runtime(root, studio_seeds=[], static_candidates=[]):
            config = discovery_config_without_generator_stages(gamedevmap=_config()["gamedevmap"])
            config["autoApproveHealthyPendingOnComplete"] = False
            config["browserQueueDrainPerRun"] = 0
            _write_artifact(
                root / "gamedevmap-active-source-dry-run.json",
                config=config,
                active_candidates=[],
                browser_candidates=_queue_rows(1),
            )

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
    assert drain["status"] == "disabled"
    assert drain["processed"] == 0
    assert calls == []
    assert [row for row in report["candidates"] if row.get("gamedevmapBrowserRecovery")] == []
