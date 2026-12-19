from __future__ import annotations

import json
from pathlib import Path

from src import build_info


def _clear_build_env(monkeypatch) -> None:
    for name in (
        build_info.BUILD_COMMIT_ENV,
        build_info.BUILD_BUILT_AT_ENV,
        build_info.BUILD_VERSION_ENV,
    ):
        monkeypatch.delenv(name, raising=False)


def test_build_info_prefers_environment(monkeypatch, tmp_path: Path) -> None:
    stamp = tmp_path / "build-info.json"
    stamp.write_text(
        json.dumps(
            {
                "commit": "from-file",
                "version": "0.0.0-file",
                "builtAt": "2026-01-01T00:00:00Z",
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(build_info, "_candidate_paths", lambda: (stamp,))
    monkeypatch.setenv(build_info.BUILD_COMMIT_ENV, "from-env")
    monkeypatch.setenv(build_info.BUILD_BUILT_AT_ENV, "2026-02-02T00:00:00Z")
    monkeypatch.setenv(build_info.BUILD_VERSION_ENV, "0.0.0-env")

    assert build_info.read_build_info() == {
        "commit": "from-env",
        "version": "0.0.0-env",
        "builtAt": "2026-02-02T00:00:00Z",
    }


def test_build_info_reads_the_packaged_stamp(monkeypatch, tmp_path: Path) -> None:
    stamp = tmp_path / "build-info.json"
    stamp.write_text(
        json.dumps({"commit": "abc123", "version": "1.4.0", "builtAt": "2026-03-03T00:00:00Z"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(build_info, "_candidate_paths", lambda: (stamp,))
    _clear_build_env(monkeypatch)

    assert build_info.read_build_info() == {
        "commit": "abc123",
        "version": "1.4.0",
        "builtAt": "2026-03-03T00:00:00Z",
    }


def test_build_info_falls_back_to_the_running_app_version(monkeypatch, tmp_path: Path) -> None:
    stamp = tmp_path / "build-info.json"
    stamp.write_text(
        json.dumps({"commit": "abc123", "builtAt": "2026-03-03T00:00:00Z"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(build_info, "_candidate_paths", lambda: (stamp,))
    _clear_build_env(monkeypatch)
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "9.8.7")

    assert build_info.read_build_info()["version"] == "9.8.7"


def test_build_info_ignores_the_unstamped_container_sentinel(monkeypatch, tmp_path: Path) -> None:
    # The image used to bake "unknown" into the env when no build arg was passed;
    # that must read as absent, not as a commit, or release verification compared
    # the string "unknown" against a real hash forever.
    monkeypatch.setattr(build_info, "_candidate_paths", lambda: (tmp_path / "missing.json",))
    monkeypatch.setenv(build_info.BUILD_COMMIT_ENV, "unknown")
    monkeypatch.setenv(build_info.BUILD_BUILT_AT_ENV, "unknown")
    monkeypatch.setenv(build_info.BUILD_VERSION_ENV, "unknown")
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "9.8.7")

    assert build_info.read_build_info() == {
        "commit": "",
        "version": "9.8.7",
        "builtAt": "",
    }


def test_build_info_is_empty_without_a_stamp(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(build_info, "_candidate_paths", lambda: (tmp_path / "missing.json",))
    _clear_build_env(monkeypatch)
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "9.8.7")

    assert build_info.read_build_info() == {
        "commit": "",
        "version": "9.8.7",
        "builtAt": "",
    }
