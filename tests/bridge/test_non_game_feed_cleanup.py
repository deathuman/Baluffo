"""In-app non-game feed cleanup: dry run, apply, rollback and idempotence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

import src.bridge.task_launch_jobs_feed as feed_module
from src.bridge.job_availability_service import JobAvailabilityService
from src.bridge.task_launch_jobs_feed import JobsFeedContext, run_non_game_feed_cleanup
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import read_json
from src.shared.utils import now_iso
from src.storage import BaluffoStore, JobRuntimeStore
from tests.helpers.jobs_rows import canonical_feed_row


def _feed_row(row_id: str, title: str, company: str, source: str, sector: str) -> dict[str, Any]:
    return {
        **canonical_feed_row(f"availability_{row_id}"),
        "id": row_id,
        "sourceJobId": row_id,
        "title": title,
        "company": company,
        "source": source,
        "sector": sector,
        "jobLink": f"https://example.com/jobs/{row_id}",
    }


def _feed_rows() -> list[dict[str, Any]]:
    return [
        _feed_row("safe-1", "Staff Site Reliability Engineer", "Zscaler", "google_sheets", "Tech"),
        _feed_row("safe-2", "Shift Manager", "Dominos", "google_sheets", "Tech"),
        _feed_row("doubtful-1", "Marketing Manager", "Hasbro", "google_sheets", "Game"),
        _feed_row("at-risk-1", "Accountant", "Ubisoft", "workable_sources", "Game"),
        _feed_row("sector-game-1", "Recruiter", "Acme", "google_sheets", "Game"),
    ]


def _seed_json_mode(data_dir: Path) -> None:
    with BaluffoStore(data_dir) as store:
        store.set_authority_mode("jobsFeed", "json", reason="test-seed")


def _save_json_atomic(path: Path, payload: Any) -> None:
    write_atomic_if_changed(path, json.dumps(payload, ensure_ascii=False, separators=(",", ":")))


def _ctx(data_dir: Path) -> JobsFeedContext:
    return JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=now_iso,
        bridge_log=lambda *_args, **_kwargs: None,
        save_json_atomic=_save_json_atomic,
    )


def _write_json_feed(data_dir: Path, rows: list[dict[str, Any]]) -> None:
    (data_dir / "jobs-unified.json").write_text(
        json.dumps(rows, ensure_ascii=False), encoding="utf-8"
    )


def _read_json_feed(data_dir: Path) -> list[dict[str, Any]]:
    payload = read_json(data_dir / "jobs-unified.json", [])
    rows = payload["jobs"] if isinstance(payload, dict) else payload
    return cast("list[dict[str, Any]]", rows)


def _data_files(data_dir: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in data_dir.iterdir() if path.is_file()}


def _seed_sqlite(
    data_dir: Path, rows: list[dict[str, Any]], mode: str = "sqlite"
) -> JobRuntimeStore:
    store = BaluffoStore(data_dir)
    store.set_authority_mode("jobsFeed", mode, reason="test-seed")
    runtime = JobRuntimeStore(store)
    runtime.replace_feed(run_id="seed", rows=rows)
    return runtime


# --- dry run -------------------------------------------------------------------------


def test_dry_run_reports_partition_and_writes_nothing_json_mode(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    rows = _feed_rows()
    _seed_json_mode(data_dir)
    _write_json_feed(data_dir, rows)
    before_feed = (data_dir / "jobs-unified.json").read_bytes()

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=True, trigger="test")

    assert result["ok"] is True
    assert result["dryRun"] is True
    assert result["rowCount"] == 5
    assert result["safe"] == 2
    assert result["doubtful"] == 1
    assert result["gameDevHeld"] == 2
    assert result["removed"] == 0
    assert result["leftovers"] == 2
    assert result["bySource"] == {"google_sheets": 2}
    assert (data_dir / "jobs-unified.json").read_bytes() == before_feed
    assert not (data_dir / "jobs-unified-light.json").exists()
    assert not (data_dir / "jobs-unified-light.json.gz").exists()
    assert not (data_dir / "jobs-unified-startup.json").exists()


def test_dry_run_writes_nothing_sqlite_mode(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    runtime = _seed_sqlite(data_dir, _feed_rows())
    generation = runtime.current_generation()

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=True, trigger="test")

    assert result["ok"] is True
    assert result["mode"] == "sqlite"
    assert result["safe"] == 2
    assert result["doubtful"] == 1
    assert result["gameDevHeld"] == 2
    assert runtime.current_generation() == generation
    assert len(runtime.current_rows()) == 5
    # The SQLite store was opened read-only for the dry run; no JSON export was written.
    assert not (data_dir / "jobs-unified.json").exists()


def test_cleanup_event_carries_by_reason_and_by_source_counts(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_json_mode(data_dir)
    _write_json_feed(data_dir, _feed_rows())
    log_events: list[tuple[str, dict[str, Any]]] = []
    diagnostics: list[dict[str, Any]] = []

    def bridge_log(_level: str, event: str, **details: Any) -> None:
        log_events.append((event, details))

    ctx = JobsFeedContext(
        data_dir=data_dir,
        jobs_fetch_report=data_dir / "jobs-fetch-report.json",
        now_iso=now_iso,
        bridge_log=bridge_log,
        save_json_atomic=_save_json_atomic,
        record_storage_diagnostic=lambda **kwargs: diagnostics.append(dict(kwargs)),
    )

    result = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="test")

    assert result["removed"] == 2
    assert result["byReason"] == {
        "no_game_dev_signal": 2,
        "gaming_adjacent_platform_toys_or_esports": 1,
        "known_game_studio": 1,
        "sector_game": 1,
    }
    assert result["bySource"] == {"google_sheets": 2}
    cleanup_event = next(
        details for event, details in log_events if event == "jobs_feed_non_game_cleanup"
    )
    assert cleanup_event["bySource"] == {"google_sheets": 2}
    assert sum(cleanup_event["bySource"].values()) == result["removed"]
    assert sum(cleanup_event["byReason"].values()) == result["removed"]
    assert diagnostics
    diagnostic_details = diagnostics[0]["details"]
    assert diagnostic_details["bySource"] == cleanup_event["bySource"]
    assert diagnostic_details["byReason"] == cleanup_event["byReason"]


# --- apply: JSON, SQLite, shadow -----------------------------------------------------


def test_apply_json_mode_drops_safe_only_and_rewrites_all_exports(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_json_mode(data_dir)
    _write_json_feed(data_dir, _feed_rows())

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=False, trigger="test")

    assert result["ok"] is True
    assert result["removed"] == 2
    assert result["kept"] == 3
    assert result["leftovers"] == 0
    kept_ids = {row["id"] for row in _read_json_feed(data_dir)}
    assert kept_ids == {"doubtful-1", "at-risk-1", "sector-game-1"}
    for name in ("jobs-unified.json", "jobs-unified-light.json", "jobs-unified-startup.json"):
        payload = read_json(data_dir / name, None)
        assert payload is not None, name
        rows = payload["jobs"] if isinstance(payload, dict) else payload
        assert {row["id"] for row in rows} <= kept_ids, name


@pytest.mark.parametrize("mode", ["sqlite", "shadow"])
def test_apply_sqlite_mode_drops_safe_and_keeps_feed_and_sqlite_equal(
    tmp_path: Path, mode: str
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    runtime = _seed_sqlite(data_dir, _feed_rows(), mode=mode)

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=False, trigger="test")

    assert result["ok"] is True
    assert result["removed"] == 2
    assert result["kept"] == 3
    assert result["leftovers"] == 0
    assert result["publishIntegrity"]["ok"] is True
    assert result["publishIntegrity"]["feedRowCount"] == 3
    assert result["publishIntegrity"]["dbRowCount"] == 3
    assert result["publishIntegrity"]["feedStateRowCount"] == 3
    sqlite_ids = {row["id"] for row in runtime.current_rows()}
    json_ids = {row["id"] for row in _read_json_feed(data_dir)}
    assert sqlite_ids == {"doubtful-1", "at-risk-1", "sector-game-1"}
    assert json_ids == sqlite_ids
    assert runtime.store.get_authority_modes()["jobsFeed"] == mode


def test_second_run_removes_zero(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    runtime = _seed_sqlite(data_dir, _feed_rows())
    ctx = _ctx(data_dir)

    first = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="test")
    generation = runtime.current_generation()
    second = run_non_game_feed_cleanup(ctx, dry_run=False, trigger="test")

    assert first["removed"] == 2
    assert second["ok"] is True
    assert second["removed"] == 0
    assert second["safe"] == 0
    assert second["leftovers"] == 0
    assert runtime.current_generation() == generation


# --- rollback ------------------------------------------------------------------------


def test_cleanup_publish_with_leftovers_still_asserts_integrity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    runtime = _seed_sqlite(data_dir, _feed_rows())
    monkeypatch.setattr(
        feed_module, "_verify_non_game_cleanup", lambda *_args, **_kwargs: (2, 3, 1)
    )

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=False, trigger="test")

    assert result["ok"] is True
    assert result["removed"] == 2
    assert result["kept"] == 3
    assert result["leftovers"] == 1
    assert result["publishIntegrity"]["checked"] is True
    assert result["publishIntegrity"]["ok"] is True
    assert result["publishIntegrity"]["feedRowCount"] == 3
    assert result["publishIntegrity"]["dbRowCount"] == 3
    assert result["publishIntegrity"]["feedStateRowCount"] == 3
    assert len(runtime.current_rows()) == 3


def test_sqlite_apply_failure_rolls_back_generation_and_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    rows = _feed_rows()
    runtime = _seed_sqlite(data_dir, rows)
    original_generation = runtime.current_generation()
    original_rows = runtime.current_rows()

    def failing_export(*_args: Any, **_kwargs: Any) -> bool:
        return False

    monkeypatch.setattr(feed_module, "export_jobs_feed_from_sqlite", failing_export)

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=False, trigger="test")

    assert result["ok"] is False
    assert result["removed"] == 0
    assert result["leftovers"] == 2
    assert runtime.current_generation() == original_generation
    assert runtime.current_rows() == original_rows
    # The failed export rolled the authority back; the feed stays on the prior generation.
    assert _read_json_feed(data_dir) == []


def test_json_apply_failure_restores_original_feed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    rows = _feed_rows()
    _seed_json_mode(data_dir)
    _write_json_feed(data_dir, rows)
    original = (data_dir / "jobs-unified.json").read_text(encoding="utf-8")

    def failing_write(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(feed_module, "_write_json_feed_exports", failing_write)

    result = run_non_game_feed_cleanup(_ctx(data_dir), dry_run=False, trigger="test")

    assert result["ok"] is False
    assert result["removed"] == 0
    assert result["leftovers"] == 2
    assert (data_dir / "jobs-unified.json").read_text(encoding="utf-8") == original


# --- service hooks -------------------------------------------------------------------


def test_post_pipeline_publication_reports_and_applies_non_game_cleanup(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    _seed_json_mode(data_dir)
    _write_json_feed(data_dir, _feed_rows())
    (data_dir / "jobs-availability-sweep-plan.json").write_text('{"rows":[]}', encoding="utf-8")
    service = JobAvailabilityService(
        data_dir=data_dir, local_store_factory=lambda: None, enforce_direct=False
    )

    result = service.post_pipeline_publication({"runId": "pipeline_1"})

    cleanup = result["nonGameCleanup"]
    assert cleanup["ok"] is True
    assert cleanup["trigger"] == "pipeline_publish"
    assert cleanup["safe"] == 2
    assert cleanup["doubtful"] == 1
    assert cleanup["gameDevHeld"] == 2
    assert cleanup["removed"] == 2
    assert cleanup["leftovers"] == 0
    assert {row["id"] for row in _read_json_feed(data_dir)} == {
        "doubtful-1",
        "at-risk-1",
        "sector-game-1",
    }
