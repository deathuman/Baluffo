from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, datetime
from email.message import Message
from urllib.error import HTTPError

import pytest

from src import source_sync as sync
from src.source_sync_shard import build_sharded_snapshot_bundle, shard_key
from tests.source_sync_helpers import source_sync_test_root, v2_monolith_writes  # noqa: F401
from tests.source_sync_http_fakes import FakeResponse, Recorder

# The shard model groups rows by the first hex character of their identity, so
# leaving one group empty gives the changed row a shard of its own.
_RESERVED_SHARD_PREFIX = "0"
# Non-repeating hex text keeps gzip from collapsing the generation: 9,250 bytes
# render ~18.5 KB of text per row, so the first push really uploads every shard.
_PADDED_NAME_BYTES = 9_250
# Tuned so the generation serializes to ~25.9 MB.
_GENERATION_ROWS = 1_361


def _sharded_source_row(index: int) -> dict:
    return {
        "adapter": "static",
        "listing_url": f"https://studio-{index}.example/jobs",
        "name": hashlib.shake_128(f"row-{index}".encode()).hexdigest(_PADDED_NAME_BYTES),
        "registryState": "active",
    }


def _large_sharded_generation() -> tuple[list[dict], list[dict]]:
    """Build a ~25.9 MB generation plus rows that own the reserved shard group."""
    rows: list[dict] = []
    changed: list[dict] = []
    index = 0
    while len(rows) < _GENERATION_ROWS or len(changed) < 2:
        candidate = _sharded_source_row(index)
        if shard_key(candidate)[0] == _RESERVED_SHARD_PREFIX:
            changed.append(candidate)
        else:
            rows.append(candidate)
        index += 1
    return rows, changed


def _empty_remote_recorder() -> Recorder:
    """A fake remote with no committed manifest and no legacy snapshot."""
    return Recorder(
        [
            FakeResponse(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
            HTTPError(
                url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync/manifest.json?ref=main",
                code=404,
                msg="Not Found",
                hdrs=Message(),
                fp=None,
            ),
            HTTPError(
                url="https://api.github.com/repos/owner/repo/contents/baluffo/source-sync.json?ref=main",
                code=404,
                msg="Not Found",
                hdrs=Message(),
                fp=None,
            ),
        ]
    )


def _unchanged_sharded_remote_opener(local: dict) -> Recorder:
    remote_snapshot = sync.build_snapshot(local, source_label="admin_bridge")
    bundle = build_sharded_snapshot_bundle(remote_snapshot, max_shard_size=10_000)
    shard = bundle["shards"][0]
    encoded_manifest = base64.b64encode(json.dumps(bundle["manifest"]).encode("utf-8")).decode(
        "ascii"
    )
    return Recorder(
        [
            FakeResponse(201, {"token": "inst_token", "expires_at": "2099-03-10T10:00:00Z"}),
            FakeResponse(200, {"sha": "manifest-sha", "content": encoded_manifest}),
            FakeResponse(
                200,
                {
                    "sha": "shard-sha",
                    "content": base64.b64encode(shard.payload_bytes).decode("ascii"),
                },
            ),
        ]
    )


def test_dry_run_returns_diff_without_side_effects(source_sync_test_root):
    source_sync_test_root.write_packaged_config()
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    opener = _empty_remote_recorder()
    local = {
        "active": [{"adapter": "static", "listing_url": "https://dryrun.example/jobs"}],
        "pending": [],
        "rejected": [],
    }
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        result = sync.push_sources_snapshot(cfg, local, dry_run=True, opener=opener)
    finally:
        sync.build_app_jwt = original_build_jwt
    assert result["pushed"] is False
    assert result["dryRun"] is True
    assert result["wouldChange"] is True
    assert result["remoteSha"] == ""
    assert result["skipReason"] == "dryRun"
    assert len(opener.calls) == 3
    assert v2_monolith_writes(opener.calls) == []


def test_dry_run_unchanged_sharded_remote_preserves_dry_run_contract(
    source_sync_test_root, monkeypatch
):
    source_sync_test_root.write_packaged_config()
    local = {
        "active": [{"adapter": "static", "listing_url": "https://dryrun-noop.example/jobs"}],
        "pending": [],
        "rejected": [],
    }
    monkeypatch.setattr(sync, "now_iso", lambda: "2026-04-09T20:55:07.978053+00:00")
    opener = _unchanged_sharded_remote_opener(local)
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        result = sync.push_sources_snapshot(cfg, local, dry_run=True, opener=opener)
    finally:
        sync.build_app_jwt = original_build_jwt

    assert result["pushed"] is False
    assert result["dryRun"] is True
    assert result["wouldChange"] is False
    assert result["skipReason"] == "dryRun"
    assert result["counters"]["totalPushes"] == 0
    assert result["counters"]["noOpSkips"] == 0
    assert len(opener.calls) == 3
    assert v2_monolith_writes(opener.calls) == []


def test_push_unchanged_sharded_remote_skips_writes(source_sync_test_root, monkeypatch):
    source_sync_test_root.write_packaged_config()
    local = {
        "active": [{"adapter": "static", "listing_url": "https://push-noop.example/jobs"}],
        "pending": [],
        "rejected": [],
    }
    monkeypatch.setattr(sync, "now_iso", lambda: "2026-04-09T20:55:07.978053+00:00")
    opener = _unchanged_sharded_remote_opener(local)
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        result = sync.push_sources_snapshot(cfg, local, opener=opener)
    finally:
        sync.build_app_jwt = original_build_jwt

    assert result["pushed"] is False
    assert result["skipped"] is True
    assert result["skipReason"] == "no_meaningful_change"
    assert result["counters"]["totalPushes"] == 1
    assert result["counters"]["noOpSkips"] == 1
    assert len(opener.calls) == 3
    assert v2_monolith_writes(opener.calls) == []


def test_daily_counters_reset_on_date_boundary(source_sync_test_root, monkeypatch):
    source_sync_test_root.write_packaged_config()
    original_now_utc = sync.now_utc
    try:
        monkeypatch.setattr(sync, "now_utc", lambda: datetime(2026, 5, 4, tzinfo=UTC))
        first = sync.record_sync_counters(
            totalPushes=7,
            totalPulls=2,
            noOpSkips=1,
            conflictsDetected=1,
            conflictsResolved=1,
            tombstonesSuppressed=3,
            sourcesAdded=4,
            sourcesRemoved=5,
        )
        assert first["date"] == "2026-05-04"
        assert first["totalPushes"] == 7
        assert first["totalPulls"] == 2
        monkeypatch.setattr(sync, "now_utc", lambda: datetime(2026, 5, 5, tzinfo=UTC))
        second = sync.record_sync_counters(totalPulls=1)
    finally:
        monkeypatch.setattr(sync, "now_utc", original_now_utc)
    assert second["date"] == "2026-05-05"
    assert second["totalPushes"] == 0
    assert second["totalPulls"] == 1
    assert second["noOpSkips"] == 0
    assert second["conflictsDetected"] == 0
    assert second["conflictsResolved"] == 0


def test_snapshot_size_warning_and_rejection(source_sync_test_root, monkeypatch):
    source_sync_test_root.write_packaged_config()
    huge_url = "https://example.com/jobs/" + ("a" * 256)
    local = {
        "active": [
            {
                "adapter": "static",
                "listing_url": f"{huge_url}/{idx}",
                "name": f"{'x' * 512}-{idx}",
            }
            for idx in range(5_000)
        ],
        "pending": [],
        "rejected": [],
    }
    fixed_now = "2026-04-09T20:55:07.978053+00:00"
    monkeypatch.setattr(sync, "now_iso", lambda: fixed_now)
    snapshot = sync.build_snapshot(local)
    snapshot_size_bytes = len(
        json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    )
    bundle = build_sharded_snapshot_bundle(
        snapshot,
        max_shard_size=sync.DEFAULT_SOURCE_SYNC_SHARD_SIZE_BYTES,
    )
    pushed_bytes = int(bundle["metrics"]["shardsPushedBytes"])
    assert 0 < pushed_bytes < snapshot_size_bytes
    monkeypatch.setattr(sync, "SNAPSHOT_SIZE_WARN_BYTES", pushed_bytes - 1)
    opener = _empty_remote_recorder()
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    cfg.max_snapshot_size_bytes = snapshot_size_bytes + 1
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        result = sync.push_sources_snapshot(cfg, local, opener=opener)
    finally:
        sync.build_app_jwt = original_build_jwt
    assert result["pushed"] is True
    assert result["sizeWarning"] is True
    assert result["sizeBytes"] == snapshot_size_bytes
    assert result["maxSnapshotSizeBytes"] == snapshot_size_bytes + 1
    assert result["snapshotFormat"] == "sharded-v3"
    assert v2_monolith_writes(opener.calls) == []

    with sync._AUTH_MANAGER_LOCK:  # noqa: SLF001
        sync._AUTH_MANAGER.clear()  # noqa: SLF001
    monkeypatch.setattr(sync, "DEFAULT_SOURCE_SYNC_SHARD_SIZE_BYTES", 100)
    rejection_opener = _empty_remote_recorder()
    cfg.max_snapshot_size_bytes = snapshot_size_bytes - 1
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        with pytest.raises(sync.SyncOperationError) as ctx:
            sync.push_sources_snapshot(cfg, local, opener=rejection_opener)
    finally:
        sync.build_app_jwt = original_build_jwt
    assert ctx.value.code == "snapshot_too_large"
    assert ctx.value.fields["sizeBytes"] == snapshot_size_bytes
    assert ctx.value.fields["maxSnapshotSizeBytes"] == snapshot_size_bytes - 1
    assert ctx.value.fields["sizeWarning"] is True
    assert len(rejection_opener.calls) == 3
    assert v2_monolith_writes(rejection_opener.calls) == []


def test_large_mostly_unchanged_generation_skips_snapshot_size_warning(
    source_sync_test_root, monkeypatch
):
    """The producer warns on uploaded shard bytes, not on the total generation.

    A 25.9 MB generation that uploads ~11 KB of changed shards is healthy. The
    first push of that same generation uploads every shard and must still report
    write pressure, so the producer keeps warning on real uploads.
    """
    source_sync_test_root.write_packaged_config()
    monkeypatch.setattr(sync, "now_iso", lambda: "2026-06-01T10:00:00+00:00")
    rows, changed_rows = _large_sharded_generation()
    opener = _empty_remote_recorder()
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        initial = sync.push_sources_snapshot(
            cfg, {"active": rows, "pending": [], "rejected": []}, opener=opener
        )
        # Register the branch name so the fake resolves the manifest the second
        # push reads, including its pre-commit concurrent-update check.
        opener.commit_tree["main"] = opener.commit_tree[opener.head_commit]
        incremental = sync.push_sources_snapshot(
            cfg,
            {"active": [*rows, changed_rows[0]], "pending": [], "rejected": []},
            opener=opener,
        )
        # A 500 on the next changed-shard upload routes through the transient
        # retry, which re-pushes against the generation the first attempt did
        # not commit.
        opener.fail_next_blob_status = 500
        retried = sync.push_sources_snapshot(
            cfg,
            {"active": [*rows, *changed_rows], "pending": [], "rejected": []},
            opener=opener,
        )
    finally:
        sync.build_app_jwt = original_build_jwt

    # First generation: every shard is new, so real write pressure still warns.
    assert initial["pushed"] is True
    assert initial["changedShardCount"] == initial["shardCount"] == 15
    assert initial["shardsPushedBytes"] > sync.SNAPSHOT_SIZE_WARN_BYTES
    assert initial["sizeWarning"] is True

    # Same ~25.9 MB generation, one ~11 KB shard changed: no pressure warning.
    assert incremental["pushed"] is True
    assert incremental["skipped"] is False
    assert 25_900_000 <= incremental["sizeBytes"] <= 26_000_000
    assert incremental["shardCount"] == 16
    assert incremental["changedShardCount"] == 1
    assert 10_000 <= incremental["shardsPushedBytes"] <= 12_000
    assert incremental["sizeWarning"] is False

    # The retry uploads only the changed shard, so total size and pushed bytes
    # diverge; a consumed 500 plus a successful push proves the retry ran.
    assert opener.fail_next_blob_status == 0
    assert retried["pushed"] is True
    assert retried["shardCount"] == 16
    assert retried["changedShardCount"] == 1
    assert retried["sizeBytes"] > sync.SNAPSHOT_SIZE_WARN_BYTES
    assert retried["shardsPushedBytes"] < sync.SNAPSHOT_SIZE_WARN_BYTES
    assert retried["sizeWarning"] is False
    assert v2_monolith_writes(opener.calls) == []


def test_default_snapshot_limit_allows_large_runtime_snapshot(source_sync_test_root, monkeypatch):
    source_sync_test_root.write_packaged_config()
    old_limit = 5 * 1024 * 1024
    huge_url = "https://example.com/jobs/" + ("a" * 256)
    local = {
        "active": [
            {
                "adapter": "static",
                "listing_url": f"{huge_url}/{idx}",
                "name": f"{'x' * 900}-{idx}",
            }
            for idx in range(6_000)
        ],
        "pending": [],
        "rejected": [],
    }
    fixed_now = "2026-05-08T10:55:07.978053+00:00"
    monkeypatch.setattr(sync, "now_iso", lambda: fixed_now)
    snapshot = sync.build_snapshot(local)
    snapshot_size_bytes = len(
        json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    )
    assert old_limit < snapshot_size_bytes < sync.DEFAULT_MAX_SNAPSHOT_SIZE_BYTES
    opener = _empty_remote_recorder()
    cfg = sync.resolve_sync_config(settings={"enabled": True}, env=source_sync_test_root.env)
    original_build_jwt = sync.build_app_jwt
    try:
        sync.build_app_jwt = lambda *_a, **_k: "app.jwt.token"
        result = sync.push_sources_snapshot(cfg, local, opener=opener)
    finally:
        sync.build_app_jwt = original_build_jwt

    assert result["pushed"] is True
    assert result["sizeBytes"] == snapshot_size_bytes
    assert result["maxSnapshotSizeBytes"] == sync.DEFAULT_MAX_SNAPSHOT_SIZE_BYTES
    assert v2_monolith_writes(opener.calls) == []
