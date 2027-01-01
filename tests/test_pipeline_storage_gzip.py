from __future__ import annotations

import gzip
import json
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.request import urlopen

import pytest

from src.jobs.state_lifecycle_normalization import (
    lifecycle_archive_state_path,
    read_job_lifecycle_archive_state,
    read_job_lifecycle_state,
    write_job_lifecycle_archive_state,
    write_job_lifecycle_state,
)
from src.jobs.state_source_records import read_source_state, write_source_state
from src.pipeline_io import write_atomic_if_changed
from src.shared.json_io import (
    copy_json_file_to_storage,
    existing_json_candidate,
    gzip_backed_json_storage_path,
    read_json,
    write_json_text,
)
from src.ship import runtime_launcher as rl
from src.storage_json_metrics import record_json_text_write
from src.storage_metrics import snapshot_storage_metrics
from tests.helpers.storage_metrics import reset_storage_metrics
from tests.helpers.temp_paths import workspace_tmpdir

REPO_ROOT = Path(__file__).resolve().parents[1]


def _gzip_path(path: Path) -> Path:
    return path.with_name(path.name + ".gz")


def test_shared_json_io_does_not_import_storage_metrics() -> None:
    source = (REPO_ROOT / "src" / "shared" / "json_io.py").read_text(encoding="utf-8")

    assert "src.storage_metrics" not in source


def test_pipeline_json_reader_prefers_gzip_over_legacy_plain_file() -> None:
    with workspace_tmpdir("pipeline-gzip-reader") as tmp:
        path = Path(tmp) / "jobs-unified.json"
        path.write_text(json.dumps([{"title": "legacy"}]), encoding="utf-8")

        assert read_json(path, []) == [{"title": "legacy"}]

        with gzip.open(_gzip_path(path), mode="wt", encoding="utf-8") as handle:
            json.dump([{"title": "compressed"}], handle)

        assert read_json(path, []) == [{"title": "compressed"}]


def test_pipeline_json_writer_round_trips_gzip_backed_output() -> None:
    with workspace_tmpdir("pipeline-gzip-writer") as tmp:
        path = Path(tmp) / "jobs-unified.json"
        payload = '[{"title":"Pipeline Engineer"}]\n'

        assert write_atomic_if_changed(path, payload) is True
        assert _gzip_path(path).exists()
        assert path.exists() is False

        with gzip.open(_gzip_path(path), mode="rt", encoding="utf-8") as handle:
            assert handle.read() == payload

        assert write_atomic_if_changed(path, payload) is False


def test_pipeline_json_writer_records_storage_metrics() -> None:
    with workspace_tmpdir("pipeline-gzip-writer-metrics") as tmp:
        reset_storage_metrics(data_dir=tmp, remove_file=True)
        path = Path(tmp) / "jobs-unified-light.json"

        assert write_atomic_if_changed(path, '[{"title":"Pipeline Engineer"}]\n') is True
        metrics = snapshot_storage_metrics(tmp)

        assert metrics["writes"]["writeCount"] == 1
        artifact = metrics["writes"]["artifacts"][0]
        assert artifact["artifact"] == "jobs-unified-light.json"
        assert artifact["storageKind"] == "gzip"
        assert artifact["lastCompressedSizeBytes"] > 0


def test_shared_json_copy_helper_compresses_policy_backed_plain_source() -> None:
    with workspace_tmpdir("shared-json-copy-gzip") as tmp:
        source = Path(tmp) / "source.json"
        target = Path(tmp) / "jobs-source-state.json"
        source.write_text('{"sources":{"demo":{"status":"ok"}}}', encoding="utf-8")

        copied = copy_json_file_to_storage(source, target)

        assert copied == _gzip_path(target)
        assert copied.exists()
        assert target.exists() is False
        assert existing_json_candidate(target) == copied
        assert read_json(target, {}) == {"sources": {"demo": {"status": "ok"}}}


def test_shared_json_write_helper_leaves_non_policy_json_plain() -> None:
    with workspace_tmpdir("shared-json-write-plain") as tmp:
        path = Path(tmp) / "jobs-fetch-report.json"

        written = write_json_text(path, '{"ok":true}')

        assert written == path
        assert gzip_backed_json_storage_path(path) == path
        assert path.read_text(encoding="utf-8") == '{"ok":true}'


def test_shared_json_write_helper_records_storage_metrics_when_callback_provided() -> None:
    with workspace_tmpdir("shared-json-write-metrics") as tmp:
        reset_storage_metrics(data_dir=tmp, remove_file=True)
        path = Path(tmp) / "jobs-unified.json"

        written = write_json_text(
            path,
            '[{"ok":true}]',
            on_write=record_json_text_write,
        )
        metrics = snapshot_storage_metrics(tmp)

        assert written == _gzip_path(path)
        assert metrics["writes"]["writeCount"] == 1
        artifact = metrics["writes"]["artifacts"][0]
        assert artifact["artifact"] == "jobs-unified.json"
        assert artifact["storageKind"] == "gzip"
        assert artifact["uncompressedSizeBytes"]["total"] == len('[{"ok":true}]')
        assert artifact["compressedSizeBytes"]["total"] > 0


def test_source_state_helpers_round_trip_gzip_storage() -> None:
    with workspace_tmpdir("pipeline-source-state-gzip") as tmp:
        path = Path(tmp) / "jobs-source-state.json"
        rows = {
            "legacy_source": {
                "lastStatus": "ok",
                "lastRunAt": "2026-05-04T09:59:00Z",
                "lastCheckedAt": "2026-05-04T10:00:00Z",
                "lastSuccessAt": "2026-05-04T10:00:00Z",
                "lastKeptCount": 4,
                "consecutiveFailures": 0,
                "consecutiveZeroKept": 0,
            },
            "alias_source": {
                "lastStatus": "ok",
                "lastRunAt": "2026-05-04T11:59:00Z",
                "lastCheckedAt": "2026-05-04T12:00:00Z",
                "lastSuccessAt": "2026-05-04T12:00:00Z",
                "lastSuccessfulFetchAt": "2026-05-04T12:00:00Z",
                "lastSeenInFetchAt": "2026-05-04T12:00:00Z",
                "lastKeptCount": 2,
                "lastJobsKept": 2,
                "consecutiveFailures": 0,
                "failureCount": 0,
                "consecutiveZeroKept": 0,
                "zeroJobStreak": 0,
                "healthScore": 100,
                "health": "healthy",
                "healthReason": "last fetch kept jobs",
            },
        }

        write_source_state(path, rows)

        assert _gzip_path(path).exists()
        assert path.exists() is False
        with gzip.open(_gzip_path(path), mode="rt", encoding="utf-8") as handle:
            payload = handle.read()
        assert '"lastSuccessfulFetchAt"' in payload
        assert '"healthReason"' in payload

        source_state = read_source_state(path)
        legacy = source_state["legacy_source"]
        assert legacy["lastSuccessfulFetchAt"] == "2026-05-04T10:00:00Z"
        assert legacy["lastSeenInFetchAt"] == "2026-05-04T10:00:00Z"
        assert legacy["lastKeptCount"] == 4
        assert legacy["consecutiveFailures"] == 0
        assert legacy["consecutiveZeroKept"] == 0
        assert "lastJobsKept" not in legacy
        assert "failureCount" not in legacy
        assert "zeroJobStreak" not in legacy
        assert legacy["healthScore"] == 100
        assert legacy["health"] == "healthy"
        assert legacy["healthReason"] == "last fetch kept jobs"

        alias = source_state["alias_source"]
        assert alias["lastSuccessfulFetchAt"] == "2026-05-04T12:00:00Z"
        assert alias["lastSeenInFetchAt"] == "2026-05-04T12:00:00Z"
        assert alias["lastKeptCount"] == 2
        assert alias["consecutiveFailures"] == 0
        assert alias["consecutiveZeroKept"] == 0
        assert "lastJobsKept" not in alias
        assert "failureCount" not in alias
        assert "zeroJobStreak" not in alias
        assert alias["healthScore"] == 100
        assert alias["health"] == "healthy"
        assert alias["healthReason"] == "last fetch kept jobs"


def test_lifecycle_state_helpers_round_trip_gzip_storage() -> None:
    with workspace_tmpdir("pipeline-lifecycle-state-gzip") as tmp:
        path = Path(tmp) / "jobs-lifecycle-state.json"
        rows = {
            "job-1": {
                "status": "active",
                "title": "Game Designer",
            }
        }

        write_job_lifecycle_state(path, rows)

        assert _gzip_path(path).exists()
        assert path.exists() is False
        lifecycle_state = read_job_lifecycle_state(path)
        assert lifecycle_state["job-1"]["status"] == "active"
        assert lifecycle_state["job-1"]["title"] == "Game Designer"


def test_source_state_stale_alias_converges_through_normalize_and_save() -> None:
    """Phase 2/4 of the counter collapse (docs/DATA_CONTRACT.md section 2.5):
    heal, don't rewrite — and never re-emit. A legacy payload storing counters
    only under alias names converges onto the canonical counters with their
    VALUES preserved after the normal read-modify-write cycle, and alias keys
    are absent from the persisted payload (alias spellings are a wire-side
    surface only; the earlier "convergence" assertion passed vacuously on
    all-zero rows because the whitelist stripped aliases before the heal)."""

    canonical_values = {
        "src_a": {"lastKeptCount": 7, "consecutiveZeroKept": 0, "consecutiveFailures": 2},
        "src_b": {"lastKeptCount": 3, "consecutiveZeroKept": 0, "consecutiveFailures": 0},
    }
    legacy_rows = {
        "src_a": {"lastStatus": "ok", "lastJobsKept": 7, "zeroJobStreak": 0, "failureCount": 2},
        "src_b": {"lastStatus": "ok", "lastJobsKept": 3},
    }
    with workspace_tmpdir("source-state-heal") as tmp:
        state_path = Path(tmp) / "jobs-source-state.json"
        write_source_state(state_path, legacy_rows)
        with gzip.open(_gzip_path(state_path), mode="rt", encoding="utf-8") as handle:
            persisted = handle.read()
        reread = read_source_state(state_path)
    for name, row in reread.items():
        for canonical, value in canonical_values[name].items():
            assert row.get(canonical) == value, (name, canonical, row.get(canonical))
        for alias in ("lastJobsKept", "zeroJobStreak", "failureCount"):
            assert alias not in row, (name, alias)
    for alias in ("lastJobsKept", "zeroJobStreak", "failureCount"):
        assert f'"{alias}"' not in persisted, alias


def test_lifecycle_reader_streams_normalized_jobs_without_whole_payload_parse(
    tmp_path: Path, monkeypatch
) -> None:
    from src.jobs import state_lifecycle_normalization as lifecycle_normalization

    state_path = tmp_path / "jobs-lifecycle-state.json"
    rows = {
        f"job-{index}": {
            "status": "active",
            "title": f"Game Designer {index}",
            "company": "Studio",
            "source": "static_source::example",
            "sourceJobId": f"job-{index}",
            "availabilityAliases": [f"availability:job-{index}"],
        }
        for index in range(250)
    }
    write_job_lifecycle_state(state_path, rows)

    def fail_whole_payload_read(_path, _default=None):
        raise AssertionError("lifecycle reader fell back to the whole-payload parser")

    monkeypatch.setattr(lifecycle_normalization, "read_json_object", fail_whole_payload_read)

    lifecycle_state = read_job_lifecycle_state(state_path)

    assert list(lifecycle_state) == list(rows)
    assert lifecycle_state["job-249"]["title"] == "Game Designer 249"


def test_lifecycle_reader_handles_jobs_before_metadata() -> None:
    with workspace_tmpdir("pipeline-lifecycle-jobs-first") as tmp:
        path = Path(tmp) / "jobs-lifecycle-state.json"
        path.write_text(
            json.dumps(
                {
                    "jobs": {
                        "job-first": {
                            "status": "active",
                            "title": "First",
                        }
                    },
                    "schemaVersion": "1.0",
                    "updatedAt": "2026-01-01T00:00:00+00:00",
                }
            ),
            encoding="utf-8",
        )

        lifecycle_state = read_job_lifecycle_state(path)

        assert lifecycle_state == {"job-first": {"status": "active", "title": "First"}}


def test_lifecycle_reader_rejects_trailing_or_truncated_json() -> None:
    with workspace_tmpdir("pipeline-lifecycle-malformed") as tmp:
        path = Path(tmp) / "jobs-lifecycle-state.json"
        path.write_text('{"jobs":{"job-1":{"status":"active"}}} trailing', encoding="utf-8")
        assert read_job_lifecycle_state(path) == {}

        path.write_text('{"jobs":{"job-1":{"status":"active"}}', encoding="utf-8")
        assert read_job_lifecycle_state(path) == {}

        path.write_text('{"jobs":[]}', encoding="utf-8")
        assert read_job_lifecycle_state(path) == {}

        path.write_text(
            '{"schemaVersion":"1.0","updatedAt":"2026-01-01",'
            '"jobs":{"job-1":{"status":"active"}},}',
            encoding="utf-8",
        )
        assert read_job_lifecycle_state(path) == {}

        path.write_text(
            '{"schemaVersion":"1.0","updatedAt":"2026-01-01",'
            '"jobs":{"job-1":{"status":"active"},}}',
            encoding="utf-8",
        )
        assert read_job_lifecycle_state(path) == {}


def test_lifecycle_reader_handles_row_larger_than_parser_block(tmp_path: Path) -> None:
    state_path = tmp_path / "jobs-lifecycle-state.json"
    large_title = "x" * (300 * 1024)
    write_job_lifecycle_state(
        state_path,
        {"job-large": {"status": "active", "title": large_title}},
    )

    lifecycle_state = read_job_lifecycle_state(state_path)

    assert lifecycle_state["job-large"]["title"] == large_title


def test_lifecycle_reader_does_not_reset_on_invalid_utf8(tmp_path: Path) -> None:
    state_path = tmp_path / "jobs-lifecycle-state.json"
    state_path.write_bytes(b'{"jobs":{"job-1":{"title":"\xff"}}}')

    with pytest.raises(UnicodeDecodeError):
        read_job_lifecycle_state(state_path)


def test_lifecycle_reader_does_not_reset_on_truncated_gzip(tmp_path: Path) -> None:
    state_path = tmp_path / "jobs-lifecycle-state.json"
    write_job_lifecycle_state(state_path, {"job-1": {"status": "active"}})
    gzip_path = _gzip_path(state_path)
    payload = gzip_path.read_bytes()
    gzip_path.write_bytes(payload[:-10])

    with pytest.raises(EOFError):
        read_job_lifecycle_state(state_path)


def test_lifecycle_state_reader_accepts_legacy_plain_json() -> None:
    with workspace_tmpdir("pipeline-lifecycle-state-legacy") as tmp:
        path = Path(tmp) / "jobs-lifecycle-state.json"
        path.write_text(
            json.dumps({"jobs": {"job-legacy": {"status": "likely_removed", "title": "Legacy"}}}),
            encoding="utf-8",
        )

        lifecycle_state = read_job_lifecycle_state(path)
        assert lifecycle_state["job-legacy"]["status"] == "likely_removed"
        assert lifecycle_state["job-legacy"]["title"] == "Legacy"


def test_lifecycle_archive_helpers_round_trip_gzip_storage() -> None:
    with workspace_tmpdir("pipeline-lifecycle-archive-gzip") as tmp:
        state_path = Path(tmp) / "jobs-lifecycle-state.json"
        archive_path = lifecycle_archive_state_path(state_path, 2024)
        rows = {
            "job-archive-1": {
                "status": "archived",
                "archivedAt": "2024-05-04T12:00:00+00:00",
                "removedAt": "2024-04-01T12:00:00+00:00",
                "title": "Archived Game Designer",
            }
        }

        write_job_lifecycle_archive_state(archive_path, rows)

        assert _gzip_path(archive_path).exists()
        assert archive_path.exists() is False
        archive_state = read_job_lifecycle_archive_state(archive_path)
        assert archive_state["job-archive-1"]["status"] == "archived"
        assert archive_state["job-archive-1"]["title"] == "Archived Game Designer"


def test_hot_lifecycle_reader_ignores_cold_archive_rows() -> None:
    with workspace_tmpdir("pipeline-lifecycle-hot-ignores-archive") as tmp:
        state_path = Path(tmp) / "jobs-lifecycle-state.json"
        archive_path = lifecycle_archive_state_path(state_path, 2024)
        write_job_lifecycle_state(
            state_path,
            {"job-hot": {"status": "active", "title": "Hot Game Designer"}},
        )
        write_job_lifecycle_archive_state(
            archive_path,
            {
                "job-archive-1": {
                    "status": "archived",
                    "archivedAt": "2024-05-04T12:00:00+00:00",
                    "removedAt": "2024-04-01T12:00:00+00:00",
                    "title": "Cold Game Designer",
                }
            },
        )

        hot_rows = read_job_lifecycle_state(state_path)
        assert "job-hot" in hot_rows
        assert hot_rows["job-hot"]["title"] == "Hot Game Designer"
        assert "job-archive-1" not in hot_rows


def test_lifecycle_reader_short_circuits_when_already_normalized(
    tmp_path: Path, monkeypatch
) -> None:
    """Writer-produced files are normalized by construction; re-reading must skip
    the per-row normalize pass (regression for the 35 MB seeded-state benchmark,
    where reload+renormalize dominated fetch/loading_state at ~38 s / 770 MiB)."""
    from src.jobs import state_lifecycle_normalization as sl

    state_path = tmp_path / "jobs-lifecycle-state.json"
    write_job_lifecycle_state(
        state_path,
        {"job-a": {"status": "active", "title": "Time Tracker"}},
    )

    called: list[str] = []
    real_normalize = sl.normalize_job_lifecycle_payload

    def tracking_normalize(payload, **kwargs):
        called.append("hit")
        return real_normalize(payload, **kwargs)

    monkeypatch.setattr(sl, "normalize_job_lifecycle_payload", tracking_normalize)

    rows = read_job_lifecycle_state(state_path)
    assert rows["job-a"]["status"] == "active"
    # Writer-normalized payload must NOT trigger re-normalize on read.
    assert called == []


def test_lifecycle_reader_falls_back_when_normalization_needed(tmp_path: Path, monkeypatch) -> None:
    """Legacy/dirty shape (missing schemaVersion or non-list availabilityEvidence)
    must still go through the full normalize path."""
    from src.jobs import state_lifecycle_normalization as sl

    state_path = tmp_path / "jobs-lifecycle-state.json"
    # No schemaVersion marker, and availabilityAliases is wrong shape (string
    # instead of list) so the short-circuit must ripple into full normalization.
    state_path.write_text(
        json.dumps(
            {
                "jobs": {
                    "job-b": {
                        "status": "active",
                        "title": "Dirty",
                        "availabilityAliases": "not-a-list",
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    called: list[str] = []
    real_normalize = sl.normalize_job_lifecycle_payload

    def tracking_normalize(payload, **kwargs):
        called.append("hit")
        return real_normalize(payload, **kwargs)

    monkeypatch.setattr(sl, "normalize_job_lifecycle_payload", tracking_normalize)

    rows = read_job_lifecycle_state(state_path)
    assert rows["job-b"]["status"] == "active"
    assert called == ["hit"]
    # Normalization strips empty values; legacy strings in aliases get dropped.
    assert "availabilityAliases" not in rows["job-b"] or isinstance(
        rows["job-b"]["availabilityAliases"], list
    )


def test_runtime_launcher_serves_gzip_backed_pipeline_data() -> None:
    with workspace_tmpdir("pipeline-runtime-gzip") as tmp:
        root = Path(tmp) / "site"
        root.mkdir(parents=True, exist_ok=True)
        (root / "jobs.html").write_text("<html>jobs</html>\n", encoding="utf-8")
        data_dir = Path(tmp) / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        with gzip.open(
            data_dir / "jobs-unified-light.json.gz", mode="wt", encoding="utf-8"
        ) as handle:
            json.dump([{"title": "Compressed Runtime"}], handle)

        handler = rl.build_site_request_handler(
            root,
            runtime_data_dir=data_dir,
            static_data_dir=data_dir,
            startup_probe=False,
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(
                f"http://127.0.0.1:{server.server_address[1]}/data/jobs-unified-light.json",
                timeout=2.0,
            ) as response:
                assert response.headers.get("Content-Encoding") == "gzip"
                payload = gzip.decompress(response.read()).decode("utf-8")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

        assert "Compressed Runtime" in payload


def test_runtime_launcher_serves_large_gzip_backed_pipeline_snapshot() -> None:
    fixture_rows = [
        {
            "id": f"large-fixture-{idx:04d}",
            "title": f"Runtime Fixture Role {idx:04d}",
            "company": "Runtime Fixture Studio",
            "city": "Remote",
            "country": "US",
            "locationSummary": "Remote, US",
            "jobLink": f"https://example.com/jobs/large-fixture-{idx:04d}",
            "source": "test_fixture",
        }
        for idx in range(1200)
    ]

    with workspace_tmpdir("pipeline-runtime-gzip-large") as tmp:
        root = Path(tmp) / "site"
        root.mkdir(parents=True, exist_ok=True)
        (root / "jobs.html").write_text("<html>jobs</html>\n", encoding="utf-8")
        data_dir = Path(tmp) / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        with gzip.open(
            data_dir / "jobs-unified-light.json.gz", mode="wt", encoding="utf-8"
        ) as handle:
            json.dump(fixture_rows, handle)

        handler = rl.build_site_request_handler(
            root,
            runtime_data_dir=data_dir,
            static_data_dir=data_dir,
            startup_probe=False,
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urlopen(
                f"http://127.0.0.1:{server.server_address[1]}/data/jobs-unified-light.json",
                timeout=5.0,
            ) as response:
                assert response.headers.get("Content-Encoding") == "gzip"
                served_rows = json.loads(gzip.decompress(response.read()).decode("utf-8"))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

        assert served_rows == fixture_rows
