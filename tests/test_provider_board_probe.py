"""Final provider-board probe targets, static bypass, and live transport wiring."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.common.http import HttpStatusError
from src.jobs.fetch_failure_retirement import (
    STATIC_RETIRE_CONTROL_URL,
    filter_retirement_candidates_by_final_probe,
)
from src.jobs.provider_board_probe import probe_provider_board, provider_board_probe_urls


def _bamboohr_row() -> dict[str, Any]:
    return {
        "id": "bamboohr:api_url:https://closed.bamboohr.com/careers/list",
        "name": "closed.bamboohr.com (bamboohr)",
        "adapter": "bamboohr",
        "studio": "closed.bamboohr.com",
        "listing_url": "https://closed.bamboohr.com/careers",
        "api_url": "https://closed.bamboohr.com/careers/list",
        "careersUrl": "https://closed.bamboohr.com/careers/list",
        "currentUrl": "https://closed.bamboohr.com/careers",
        "enabledByDefault": True,
        "registryState": "active",
    }


def test_pipeline_keeps_fetch_transport_open_for_final_probe(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from types import SimpleNamespace

    from src.jobs import pipeline as pipeline_mod
    from src.jobs import pipeline_execution_flow as flow
    from tests.helpers.pipeline_setup import make_pipeline_setup

    class FakeFetcher:
        closed = False

        def fetch_text(self, url: str, timeout_s: int) -> str:
            raise HttpStatusError(401, url)

        def close(self) -> None:
            self.closed = True

    class FakeRedirect:
        closed = False

        def close(self) -> None:
            self.closed = True

    fetcher = FakeFetcher()
    redirect = FakeRedirect()
    task_runtime_stub = SimpleNamespace(
        task_rows={}, task_lock=None, thread_local=None, finalization_phase_key=""
    )
    setup: Any = make_pipeline_setup(
        tmp_path,
        async_fetcher=fetcher,
        redirect_resolver=redirect,
        fetch_text_impl=fetcher.fetch_text,
        using_default_loaders=False,
        task_runtime=task_runtime_stub,
        progress_phase={"key": "executing_sources", "label": "Executing sources"},
        stage_config=SimpleNamespace(timeout_s=9),
    )
    monkeypatch.setattr(flow, "run_source_execution_stage", lambda **_kwargs: None)
    monkeypatch.setattr(flow, "_attach_static_source_provenance", lambda _reports: None)
    monkeypatch.setattr(flow, "_attach_provider_migration_metadata", lambda _reports: None)
    flow.execute_pipeline_sources(setup)
    assert fetcher.closed is False
    assert redirect.closed is False
    flow.close_pipeline_runtime_resources(setup)
    assert fetcher.closed is True
    assert redirect.closed is True

    fetcher.closed = False
    redirect.closed = False
    finalized: dict[str, Any] = {}

    def fake_finalize(**kwargs: Any) -> dict[str, Any]:
        finalized.update(kwargs)
        assert fetcher.closed is False
        assert redirect.closed is False
        return {}

    monkeypatch.setattr(
        pipeline_mod.pipeline_run_setup_mod,
        "prepare_pipeline_run",
        lambda **_kwargs: make_pipeline_setup(
            tmp_path,
            async_fetcher=fetcher,
            redirect_resolver=redirect,
            fetch_text_impl=fetcher.fetch_text,
            progress_phase={"key": "executing_sources", "label": "Executing sources"},
            stage_config=SimpleNamespace(timeout_s=9),
        ),
    )
    monkeypatch.setattr(
        pipeline_mod.pipeline_execution_flow_mod,
        "execute_pipeline_sources",
        lambda _setup: None,
    )
    monkeypatch.setattr(
        pipeline_mod.pipeline_row_segments_mod, "hydrate_row_segments", lambda _setup: []
    )
    monkeypatch.setattr(pipeline_mod.pipeline_finalize_pkg, "finalize_pipeline_run", fake_finalize)
    assert pipeline_mod.run_pipeline(output_dir=tmp_path) == {}
    assert finalized["provider_probe_fetch_text"] == fetcher.fetch_text
    assert finalized["provider_probe_timeout_s"] == 9
    assert fetcher.closed is True
    assert redirect.closed is True


def test_provider_probe_targets_root_and_data_urls() -> None:
    bamboo = provider_board_probe_urls(_bamboohr_row())
    assert bamboo == [
        {"kind": "root", "url": "https://closed.bamboohr.com/careers"},
        {"kind": "data", "url": "https://closed.bamboohr.com/careers/list"},
    ]
    workable = {
        "id": "workable:account:studio",
        "name": "Studio (Workable)",
        "adapter": "workable",
        "account": "studio",
        "api_url": "https://apply.workable.com/api/v1/widget/accounts/studio?details=true",
        "careersUrl": "https://apply.workable.com/api/v1/widget/accounts/studio?details=true",
        "registryState": "active",
    }
    assert provider_board_probe_urls(workable) == [
        {"kind": "root", "url": "https://apply.workable.com/studio"},
        {
            "kind": "data",
            "url": "https://apply.workable.com/api/v1/widget/accounts/studio?details=true",
        },
    ]

    calls: list[str] = []

    def fail(url: str, _timeout_s: int) -> str:
        calls.append(url)
        raise HttpStatusError(401, url)

    result = probe_provider_board(_bamboohr_row(), fail, timeout_s=5)
    assert result["complete"] is True
    assert result["answered"] is False
    assert calls == [
        "https://closed.bamboohr.com/careers",
        "https://closed.bamboohr.com/careers/list",
    ]
    assert len(result["targets"]) == 2
    assert all(item["ok"] is False for item in result["targets"])
    assert result["terminal"] is True


def test_legacy_provider_rows_get_both_root_and_data_targets() -> None:
    legacy_bamboo = {
        "id": "bamboohr:listing_url:https://activategames.bamboohr.com/careers",
        "name": "activategames.bamboohr.com (bamboohr)",
        "adapter": "bamboohr",
        "listing_url": "https://activategames.bamboohr.com/careers",
        "careersUrl": "https://activategames.bamboohr.com/careers",
    }
    assert provider_board_probe_urls(legacy_bamboo) == [
        {"kind": "root", "url": "https://activategames.bamboohr.com/careers"},
        {"kind": "data", "url": "https://activategames.bamboohr.com/careers/list"},
    ]
    greenhouse = {
        "id": "greenhouse:slug:bandainamco",
        "name": "Bandai Namco (Greenhouse)",
        "adapter": "greenhouse",
        "slug": "bandainamco",
    }
    assert provider_board_probe_urls(greenhouse) == [
        {"kind": "root", "url": "https://boards.greenhouse.io/bandainamco"},
        {
            "kind": "data",
            "url": "https://boards-api.greenhouse.io/v1/boards/bandainamco/jobs?content=true",
        },
    ]
    lever = {
        "id": "lever:account:grand",
        "name": "Grand (Lever)",
        "adapter": "lever",
        "account": "grand",
    }
    assert provider_board_probe_urls(lever) == [
        {"kind": "root", "url": "https://jobs.lever.co/grand"},
        {"kind": "data", "url": "https://api.lever.co/v0/postings/grand?mode=json"},
    ]
    legacy_breezy = {
        "id": "breezy:board_url:https://flowplay-llc.breezy.hr/",
        "name": "Flowplay (Breezy)",
        "adapter": "breezy",
        "listing_url": "https://flowplay-llc.breezy.hr/",
    }
    assert provider_board_probe_urls(legacy_breezy) == [
        {"kind": "root", "url": "https://flowplay-llc.breezy.hr/"},
        {"kind": "data", "url": "https://flowplay-llc.breezy.hr/json"},
    ]


def test_probe_shared_root_and_data_url_fetches_once() -> None:
    row = {
        "id": "teamtailor:listing_url:https://jobs.example.com",
        "name": "Jobs (Teamtailor)",
        "adapter": "teamtailor",
        "listing_url": "https://jobs.example.com",
        "registryState": "active",
    }
    assert provider_board_probe_urls(row) == [
        {"kind": "root", "url": "https://jobs.example.com/"},
        {"kind": "data", "url": "https://jobs.example.com"},
    ]
    calls: list[str] = []

    def fail(url: str, _timeout_s: int) -> str:
        calls.append(url)
        raise HttpStatusError(401, url)

    result = probe_provider_board(row, fail, timeout_s=5)
    assert result["complete"] is True
    assert result["terminal"] is True
    assert result["answered"] is False
    assert calls == ["https://jobs.example.com/"]


def test_transient_probe_failure_skips_retirement() -> None:
    row = _bamboohr_row()
    candidate = {
        "row": row,
        "sourceId": row["id"],
        "adapter": "bamboohr",
        "evidence": {"lastError": "HTTP 401"},
    }

    def timeout(url: str, _timeout_s: int) -> str:
        raise TimeoutError(f"timed out for {url}")

    def unavailable(url: str, _timeout_s: int) -> str:
        raise HttpStatusError(503, url)

    for failing in (timeout, unavailable):
        kept, skipped = filter_retirement_candidates_by_final_probe(
            [candidate], {}, probe_fetch_text=failing, probe_timeout_s=5
        )
        assert kept == []
        assert skipped == {row["id"]: "final_probe_transient"}

    def unauthorized(url: str, _timeout_s: int) -> str:
        raise HttpStatusError(401, url)

    kept, skipped = filter_retirement_candidates_by_final_probe(
        [candidate], {}, probe_fetch_text=unauthorized, probe_timeout_s=5
    )
    assert skipped == {}
    assert len(kept) == 1
    assert kept[0]["evidence"]["finalProbe"]["terminal"] is True
    assert kept[0]["evidence"]["retirementCause"] == "consecutive_failures"


def _static_candidate(
    url: str = "https://dead.example/careers", source_id: str = "static:listing_url:dead"
) -> dict[str, Any]:
    static_row = {
        "id": source_id,
        "name": "Dead (GameDevMap)",
        "adapter": "static",
        "listing_url": url,
    }
    return {
        "row": static_row,
        "sourceId": source_id,
        "adapter": "static",
        "evidence": {"lastError": "HTTP 404", "retirementSignal": "consecutive_failures"},
    }


def test_static_candidate_is_retired_only_after_control_and_target_return_404() -> None:
    candidate = _static_candidate()
    calls: list[str] = []

    def fetch(url: str, _timeout_s: int) -> str:
        calls.append(url)
        if url == STATIC_RETIRE_CONTROL_URL:
            return "<html>control</html>"
        raise HttpStatusError(404, url)

    kept, skipped = filter_retirement_candidates_by_final_probe(
        [candidate], {}, probe_fetch_text=fetch, probe_timeout_s=5
    )

    assert calls == [STATIC_RETIRE_CONTROL_URL, "https://dead.example/careers"]
    assert skipped == {}
    assert len(kept) == 1
    probe = kept[0]["evidence"]["finalProbe"]
    assert probe["mode"] == "static"
    assert probe["terminal"] is True
    assert probe["answered"] is False
    assert probe["control"]["ok"] is True
    assert kept[0]["evidence"]["retirementCause"] == "consecutive_failures"


def test_static_candidate_that_answers_is_not_retired() -> None:
    candidate = _static_candidate()

    def fetch(url: str, _timeout_s: int) -> str:
        if url == STATIC_RETIRE_CONTROL_URL:
            return "<html>control</html>"
        return "<html>live careers page</html>"

    kept, skipped = filter_retirement_candidates_by_final_probe(
        [candidate], {}, probe_fetch_text=fetch, probe_timeout_s=5
    )
    assert kept == []
    assert skipped == {candidate["sourceId"]: "final_probe_answered"}


def test_static_candidate_transient_failure_is_not_retired() -> None:
    candidate = _static_candidate()

    def fetch(url: str, _timeout_s: int) -> str:
        if url == STATIC_RETIRE_CONTROL_URL:
            return "<html>control</html>"
        raise TimeoutError("timed out")

    kept, skipped = filter_retirement_candidates_by_final_probe(
        [candidate], {}, probe_fetch_text=fetch, probe_timeout_s=5
    )
    assert kept == []
    assert skipped == {candidate["sourceId"]: "final_probe_transient"}


def test_static_candidate_control_failure_skips_every_static_candidate() -> None:
    first = _static_candidate("https://dead.example/a", "static:listing_url:a")
    second = _static_candidate("https://dead.example/b", "static:listing_url:b")
    calls: list[str] = []

    def fetch(url: str, _timeout_s: int) -> str:
        calls.append(url)
        raise TimeoutError("control unavailable")

    kept, skipped = filter_retirement_candidates_by_final_probe(
        [first, second], {}, probe_fetch_text=fetch, probe_timeout_s=5
    )
    assert kept == []
    assert calls == [STATIC_RETIRE_CONTROL_URL]
    assert skipped == {
        first["sourceId"]: "final_probe_control_failed",
        second["sourceId"]: "final_probe_control_failed",
    }


def test_static_candidate_without_probe_transport_is_not_retired() -> None:
    candidate = _static_candidate()
    kept, skipped = filter_retirement_candidates_by_final_probe(
        [candidate], {}, probe_fetch_text=None, probe_timeout_s=5
    )
    assert kept == []
    assert skipped == {candidate["sourceId"]: "final_probe_unavailable"}
