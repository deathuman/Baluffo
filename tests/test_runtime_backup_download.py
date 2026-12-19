"""Streaming download of the kept runtime backup archive."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from src.bridge.routes.get_ops_status import handle_ops_status_routes
from src.bridge.runtime_backup import (
    create_runtime_backup,
    iter_runtime_backup_zip_chunks,
    runtime_backup_archive_size,
    runtime_backup_download_info,
)
from tests.helpers.bridge_api import FakeHandler
from tests.test_runtime_backup_restore import _make_backup


class _StreamingHandler(FakeHandler):
    def __init__(self) -> None:
        super().__init__()
        self.streams_sent: list[dict[str, Any]] = []

    def send_stream(
        self,
        chunks: Any,
        *,
        content_type: str,
        content_length: int,
        status: int = 200,
        **headers: Any,
    ) -> None:
        self.streams_sent.append(
            {
                "status": status,
                "chunks": list(chunks),
                "content_type": content_type,
                "content_length": content_length,
                "headers": headers,
            }
        )


def test_kept_backup_zip_chunks_stream_valid_archive_with_exact_size(tmp_path: Path) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    backup_dir = data_dir / "backups" / backup_id
    large_file = data_dir / "local-user-data" / "attachment-files" / "u1" / "large.bin"
    large_file.parent.mkdir(parents=True, exist_ok=True)
    large_file.write_bytes(b"x" * 600_000)
    created = create_runtime_backup(
        data_dir,
        trigger="manual",
        app_version="1.2.3",
        build_commit="download123",
    )
    backup_dir = Path(created["path"])

    expected_size = runtime_backup_archive_size(backup_dir)
    chunks = list(iter_runtime_backup_zip_chunks(backup_dir))
    assert len(chunks) > 3
    assert all(len(chunk) <= 256 * 1024 + 4096 for chunk in chunks)
    archive_bytes = b"".join(chunks)
    assert len(archive_bytes) == expected_size

    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        names = set(archive.namelist())
        assert "manifest.json" in names
        assert "local-user-data/attachment-files/u1/large.bin" in names
        extracted_manifest = archive.read("manifest.json")
        assert b"download123" in extracted_manifest
        assert archive.read("local-user-data/attachment-files/u1/large.bin") == b"x" * 600_000


def test_download_route_streams_latest_backup_without_buffering(tmp_path: Path) -> None:
    data_dir, backup_id = _make_backup(tmp_path)
    info = runtime_backup_download_info(data_dir)
    assert info["backupId"] == backup_id
    assert info["fileName"] == f"{backup_id}.zip"
    assert info["size"] == runtime_backup_archive_size(data_dir / "backups" / backup_id)

    handler = _StreamingHandler()
    api = SimpleNamespace(
        prepare_runtime_backup_download=lambda backup_id_arg="": runtime_backup_download_info(
            data_dir, backup_id_arg
        )
    )
    handled = handle_ops_status_routes(
        handler,
        api=cast(Any, api),
        path="/ops/backups/download",
        query={},
    )
    assert handled is True
    assert handler.sent == []
    assert handler.bytes_sent == []
    streams = handler.streams_sent
    assert len(streams) == 1
    stream = streams[0]
    assert stream["status"] == 200
    assert stream["content_type"] == "application/zip"
    assert stream["content_length"] == info["size"]
    assert stream["headers"]["filename"] == f"{backup_id}.zip"
    assert stream["headers"]["disposition"] == "attachment"
    assert len(stream["chunks"]) > 1
    archive_bytes = b"".join(stream["chunks"])
    assert len(archive_bytes) == info["size"]
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        assert "manifest.json" in archive.namelist()


def test_download_route_returns_not_found_without_backups(tmp_path: Path) -> None:
    handler = _StreamingHandler()
    api = SimpleNamespace(
        prepare_runtime_backup_download=lambda backup_id_arg="": runtime_backup_download_info(
            tmp_path / "empty", backup_id_arg
        )
    )
    handled = handle_ops_status_routes(
        handler,
        api=cast(Any, api),
        path="/ops/backups/download",
        query={"backupId": ["runtime-backup-20000101T000000Z"]},
    )
    assert handled is True
    assert handler.sent[-1]["status"] == 404
    assert handler.sent[-1]["payload"]["errorCode"] == "backup_not_found"
