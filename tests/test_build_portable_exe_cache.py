import json
import os
from pathlib import Path
from typing import Any
from unittest import mock

import pytest

from scripts.build_portable_exe import (
    DEFAULT_ICON_PATH,
    PORTABLE_BUILD_CACHE_RETAIN_ENV,
    _cache_entry_valid,
    _resolve_cache_retain_entries,
    _store_cache_entry,
    build_or_reuse_portable,
    parse_args,
    portable_build_fingerprint,
    portable_build_lock,
    portable_build_lock_path,
    read_portable_build_provenance,
)
from tests.helpers.temp_paths import workspace_tmpdir

pytestmark = pytest.mark.packaging


def _write_minimal_portable_tree(portable_root: Path) -> None:
    portable_root.mkdir(parents=True, exist_ok=True)
    (portable_root / "Baluffo.exe").write_text("exe", encoding="utf-8")
    (portable_root / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
    (portable_root / "ship").mkdir(exist_ok=True)


def _write_playwright_browser_payload(portable_root: Path) -> Path:
    package_dir = portable_root / "_internal" / "playwright" / "driver" / "package"
    package_dir.mkdir(parents=True, exist_ok=True)
    (package_dir / "browsers.json").write_text(
        json.dumps(
            {
                "browsers": [
                    {
                        "name": "chromium-headless-shell",
                        "revision": "1208",
                        "installByDefault": True,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    shell = (
        package_dir
        / ".local-browsers"
        / "chromium_headless_shell-1208"
        / "chrome-headless-shell-win64"
        / "chrome-headless-shell.exe"
    )
    shell.parent.mkdir(parents=True, exist_ok=True)
    shell.write_text("shell", encoding="utf-8")
    return shell


def _write_cache_entry(cache_root: Path, fingerprint: str, *, mtime: int) -> Path:
    entry = cache_root / fingerprint
    _write_minimal_portable_tree(entry / "portable")
    (entry / "manifest.json").write_text(
        json.dumps({"fingerprint": fingerprint, "inputs": {}}),
        encoding="utf-8",
    )
    os.utime(entry, (mtime, mtime))
    os.utime(entry / "manifest.json", (mtime, mtime))
    return entry


def test_parse_args_accepts_force_cache_bypass() -> None:
    with mock.patch("sys.argv", ["build_portable_exe.py", "--force"]):
        args = parse_args()
    assert args.force is True


def test_parse_args_accepts_cache_retention_limit() -> None:
    with mock.patch("sys.argv", ["build_portable_exe.py", "--cache-retain", "2"]):
        args = parse_args()
    assert args.cache_retain == 2


def test_cache_retention_uses_env_override() -> None:
    assert _resolve_cache_retain_entries(None, {PORTABLE_BUILD_CACHE_RETAIN_ENV: "3"}) == 3
    assert _resolve_cache_retain_entries(1, {PORTABLE_BUILD_CACHE_RETAIN_ENV: "3"}) == 1


def test_cache_entry_with_generated_playwright_debug_log_is_rejected() -> None:
    with workspace_tmpdir("build-portable-cache-debug-log") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        fingerprint = "a" * 64
        portable = cache_root / fingerprint / "portable"
        _write_minimal_portable_tree(portable)
        shell = _write_playwright_browser_payload(portable)
        (cache_root / fingerprint / "manifest.json").write_text(
            json.dumps({"fingerprint": fingerprint, "inputs": {}}),
            encoding="utf-8",
        )

        assert _cache_entry_valid(fingerprint=fingerprint, cache_root=cache_root)
        (shell.parent / "debug.log").write_text("generated log", encoding="utf-8")
        assert not _cache_entry_valid(fingerprint=fingerprint, cache_root=cache_root)


def test_build_or_reuse_portable_materializes_cache_hit_without_rebuilding() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        output_dir = root / "dist" / "baluffo-portable"
        cache_portable = cache_root / "abc123" / "portable"
        _write_minimal_portable_tree(cache_portable)
        (cache_root / "abc123" / "manifest.json").write_text(
            json.dumps({"fingerprint": "abc123", "inputs": {}}),
            encoding="utf-8",
        )

        with (
            mock.patch(
                "scripts.build_portable_exe.portable_build_fingerprint",
                return_value={"fingerprint": "abc123", "inputs": {}},
            ),
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch(
                "scripts.build_portable_exe.validate_frozen_desktop_platform_modules"
            ) as validator_mock,
            mock.patch("scripts.build_portable_exe.build_portable_layout") as layout_mock,
            mock.patch("scripts.build_portable_exe.run_pyinstaller") as pyinstaller_mock,
            mock.patch("scripts.build_portable_exe.run_helper_pyinstaller") as helper_mock,
        ):
            exe_path, helper_path, provenance = build_or_reuse_portable(
                output_dir=output_dir,
                version="1.2.3",
                exe_name="Baluffo",
                icon_path=DEFAULT_ICON_PATH,
                cache_root=cache_root,
                cache_retain_entries=10,
            )

        assert exe_path == output_dir / "Baluffo.exe"
        assert helper_path == output_dir / "BaluffoUpdater.exe"
        assert (output_dir / "ship").is_dir()
        assert provenance["cacheStatus"] == "hit"
        assert read_portable_build_provenance(output_dir)["fingerprint"] == "abc123"
        validator_mock.assert_called_once_with(output_dir / "Baluffo.exe")
        layout_mock.assert_not_called()
        pyinstaller_mock.assert_not_called()
        helper_mock.assert_not_called()


def test_build_or_reuse_portable_stores_cache_on_miss() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        output_dir = root / "dist" / "baluffo-portable"

        def fake_build_layout(target_dir: Path, version: str) -> Path:
            assert version == "1.2.3"
            _write_minimal_portable_tree(target_dir)
            return target_dir

        with (
            mock.patch(
                "scripts.build_portable_exe.portable_build_fingerprint",
                return_value={"fingerprint": "miss123", "inputs": {"fixture": True}},
            ),
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
            mock.patch(
                "scripts.build_portable_exe.build_portable_layout",
                side_effect=fake_build_layout,
            ) as layout_mock,
            mock.patch(
                "scripts.build_portable_exe.run_pyinstaller",
                side_effect=lambda portable_root, **_kwargs: portable_root / "Baluffo.exe",
            ) as pyinstaller_mock,
            mock.patch(
                "scripts.build_portable_exe.run_helper_pyinstaller",
                side_effect=lambda portable_root, **_kwargs: portable_root / "BaluffoUpdater.exe",
            ) as helper_mock,
        ):
            _exe_path, _helper_path, provenance = build_or_reuse_portable(
                output_dir=output_dir,
                version="1.2.3",
                exe_name="Baluffo",
                icon_path=DEFAULT_ICON_PATH,
                cache_root=cache_root,
                cache_retain_entries=10,
            )

        assert provenance["cacheStatus"] == "miss"
        assert (cache_root / "miss123" / "portable" / "Baluffo.exe").is_file()
        manifest = json.loads((cache_root / "miss123" / "manifest.json").read_text())
        assert manifest["fingerprint"] == "miss123"
        assert manifest["inputs"] == {"fixture": True}
        layout_mock.assert_called_once_with(output_dir, "1.2.3")
        pyinstaller_mock.assert_called_once()
        helper_mock.assert_called_once()


def test_build_or_reuse_portable_prunes_old_cache_entries_on_miss() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        output_dir = root / "dist" / "baluffo-portable"
        oldest = "a" * 64
        newest = "b" * 64
        _write_cache_entry(cache_root, oldest, mtime=100)
        _write_cache_entry(cache_root, newest, mtime=200)

        def fake_build_layout(target_dir: Path, _version: str) -> Path:
            _write_minimal_portable_tree(target_dir)
            return target_dir

        with (
            mock.patch(
                "scripts.build_portable_exe.portable_build_fingerprint",
                return_value={"fingerprint": "c" * 64, "inputs": {"fixture": True}},
            ),
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
            mock.patch(
                "scripts.build_portable_exe.build_portable_layout", side_effect=fake_build_layout
            ),
            mock.patch(
                "scripts.build_portable_exe.run_pyinstaller",
                side_effect=lambda portable_root, **_kwargs: portable_root / "Baluffo.exe",
            ),
            mock.patch(
                "scripts.build_portable_exe.run_helper_pyinstaller",
                side_effect=lambda portable_root, **_kwargs: portable_root / "BaluffoUpdater.exe",
            ),
        ):
            build_or_reuse_portable(
                output_dir=output_dir,
                version="1.2.3",
                exe_name="Baluffo",
                icon_path=DEFAULT_ICON_PATH,
                cache_root=cache_root,
                cache_retain_entries=2,
            )

        assert not (cache_root / oldest).exists()
        assert (cache_root / newest).is_dir()
        assert (cache_root / ("c" * 64)).is_dir()


def test_build_or_reuse_portable_prunes_old_cache_entries_on_hit() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        output_dir = root / "dist" / "baluffo-portable"
        hit = "d" * 64
        old = "e" * 64
        _write_cache_entry(cache_root, hit, mtime=100)
        _write_cache_entry(cache_root, old, mtime=200)

        with (
            mock.patch(
                "scripts.build_portable_exe.portable_build_fingerprint",
                return_value={"fingerprint": hit, "inputs": {}},
            ),
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
        ):
            build_or_reuse_portable(
                output_dir=output_dir,
                version="1.2.3",
                exe_name="Baluffo",
                icon_path=DEFAULT_ICON_PATH,
                cache_root=cache_root,
                cache_retain_entries=1,
            )

        assert (cache_root / hit).is_dir()
        assert not (cache_root / old).exists()


def test_store_cache_entry_retries_a_transiently_locked_destination() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        output_dir = root / "dist" / "baluffo-portable"
        cache_root = root / "cache"
        _write_minimal_portable_tree(output_dir)
        original_replace = Path.replace
        failures = {"remaining": 1}

        def flaky_replace(source: Path, target: Path) -> Path:
            if (
                Path(source).name.startswith(".locked123.tmp-")
                and Path(target).name == "locked123"
                and failures["remaining"] > 0
            ):
                failures["remaining"] -= 1
                raise PermissionError("locked")
            return original_replace(source, target)

        with (
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
            mock.patch("scripts.build_portable_exe.PUBLICATION_RENAME_DELAY_SECONDS", 0),
            mock.patch(
                "scripts.build_portable_exe.Path.replace",
                autospec=True,
                side_effect=flaky_replace,
            ),
        ):
            entry = _store_cache_entry(
                output_dir,
                fingerprint_payload={"fingerprint": "locked123", "inputs": {"locked": True}},
                cache_root=cache_root,
            )

        assert failures["remaining"] == 0
        assert (entry / "portable" / "Baluffo.exe").is_file()
        assert json.loads((entry / "manifest.json").read_text())["fingerprint"] == "locked123"
        assert not list(cache_root.glob(".locked123.tmp-*"))


def test_store_cache_entry_keeps_the_previous_entry_when_the_destination_stays_locked() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        output_dir = root / "dist" / "baluffo-portable"
        cache_root = root / "cache"
        _write_minimal_portable_tree(output_dir)
        entry = cache_root / "locked123"
        _write_minimal_portable_tree(entry / "portable")
        (entry / "portable" / "Baluffo.exe").write_text("previous exe", encoding="utf-8")
        (entry / "manifest.json").write_text(
            json.dumps({"fingerprint": "locked123", "inputs": {}}), encoding="utf-8"
        )
        original_replace = Path.replace

        def locked_entry_replace(source: Path, target: Path) -> Path:
            if Path(target) == entry or Path(target).name.startswith(".locked123.previous-"):
                raise PermissionError("locked")
            return original_replace(source, target)

        with (
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
            mock.patch("scripts.build_portable_exe.PUBLICATION_RENAME_DELAY_SECONDS", 0),
            mock.patch(
                "scripts.build_portable_exe.Path.replace",
                autospec=True,
                side_effect=locked_entry_replace,
            ),
        ):
            with pytest.raises(RuntimeError, match="destination is locked"):
                _store_cache_entry(
                    output_dir,
                    fingerprint_payload={"fingerprint": "locked123", "inputs": {}},
                    cache_root=cache_root,
                )

        assert (entry / "portable" / "Baluffo.exe").read_text(encoding="utf-8") == "previous exe"
        assert not list(cache_root.glob(".locked123.tmp-*"))


def test_store_cache_entry_rejects_a_staged_entry_that_fails_validation() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        output_dir = root / "dist" / "baluffo-portable"
        cache_root = root / "cache"
        _write_minimal_portable_tree(output_dir)

        with (
            mock.patch("scripts.build_portable_exe.validate_playwright_browser_payload"),
            mock.patch("scripts.build_portable_exe.validate_frozen_desktop_platform_modules"),
            mock.patch("scripts.build_portable_exe._cache_entry_dir_valid", return_value=False),
        ):
            with pytest.raises(RuntimeError, match="failed validation"):
                _store_cache_entry(
                    output_dir,
                    fingerprint_payload={"fingerprint": "bad123", "inputs": {}},
                    cache_root=cache_root,
                )

        assert not (cache_root / "bad123").exists()
        assert not list(cache_root.glob(".bad123.tmp-*"))


def test_portable_build_lock_opens_the_lock_file_without_truncating() -> None:
    with workspace_tmpdir("build-portable-lock") as tmp:
        lock_path = portable_build_lock_path(Path(tmp) / "cache")
        original_open = Path.open
        modes: list[str] = []

        def recording_open(self: Path, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
            if Path(self) == lock_path:
                modes.append(mode)
            return original_open(self, mode, *args, **kwargs)

        with (
            mock.patch(
                "scripts.build_portable_exe.Path.open",
                autospec=True,
                side_effect=recording_open,
            ),
            portable_build_lock(lock_path=lock_path, timeout_seconds=5),
        ):
            pass

        # A truncating mode lets a second first-ever build wipe the byte the
        # winner already locked, which raises PermissionError instead of waiting.
        assert modes == ["a+b"]


def test_portable_build_lock_is_exclusive_and_reports_the_holder() -> None:
    with workspace_tmpdir("build-portable-lock") as tmp:
        lock_path = portable_build_lock_path(Path(tmp) / "cache")
        with portable_build_lock(lock_path=lock_path, timeout_seconds=5):
            assert lock_path.is_file()
            with pytest.raises(
                RuntimeError, match="Another portable build is already running"
            ) as excinfo:
                with portable_build_lock(lock_path=lock_path, timeout_seconds=0):
                    pass
            assert "pid=" in str(excinfo.value)
        assert not Path(f"{lock_path}.owner").exists()
        with portable_build_lock(lock_path=lock_path, timeout_seconds=5):
            pass


def test_build_or_reuse_portable_refuses_to_run_while_the_build_lock_is_held() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        root = Path(tmp)
        cache_root = root / "cache"
        output_dir = root / "dist" / "baluffo-portable"

        with (
            portable_build_lock(lock_path=portable_build_lock_path(cache_root), timeout_seconds=5),
            mock.patch("scripts.build_portable_exe.DEFAULT_BUILD_LOCK_TIMEOUT_SECONDS", 0),
        ):
            with pytest.raises(RuntimeError, match="Another portable build is already running"):
                build_or_reuse_portable(
                    output_dir=output_dir,
                    version="1.2.3",
                    exe_name="Baluffo",
                    icon_path=DEFAULT_ICON_PATH,
                    cache_root=cache_root,
                )

        assert not output_dir.exists()


def test_portable_build_fingerprint_changes_when_icon_content_changes() -> None:
    with workspace_tmpdir("build-portable-cache") as tmp:
        icon = Path(tmp) / "app.ico"
        icon.write_bytes(b"old-icon")
        with (
            mock.patch("scripts.build_portable_exe._file_digests", return_value=[]),
            mock.patch("scripts.build_portable_exe._env_digests", return_value={}),
            mock.patch("scripts.build_portable_exe._safe_package_version", return_value=""),
            mock.patch(
                "scripts.build_portable_exe._installed_playwright_browser_revision",
                return_value="",
            ),
            mock.patch("scripts.build_portable_exe._git_remote_digest", return_value=""),
        ):
            first = portable_build_fingerprint(version="1.2.3", icon_path=icon)["fingerprint"]
            icon.write_bytes(b"new-icon")
            second = portable_build_fingerprint(version="1.2.3", icon_path=icon)["fingerprint"]

    assert first != second
