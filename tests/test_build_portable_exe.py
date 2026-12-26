import importlib.metadata
import importlib.util
import json
import os
import shutil
import time
from pathlib import Path
from typing import Any
from unittest import mock
from zipfile import ZIP_STORED, ZipFile

import pytest

from scripts import build_ship_bundle
from scripts.build_portable_exe import (
    DEFAULT_BUNDLE_VERSION,
    DEFAULT_ICON_PATH,
    MAIN_RUNTIME_COLLECT_ALL_PACKAGES,
    MAIN_RUNTIME_COLLECT_DATA_PACKAGES,
    MAIN_RUNTIME_COPY_METADATA_PACKAGES,
    MAIN_RUNTIME_EXCLUDED_MODULES,
    MAIN_RUNTIME_HIDDEN_IMPORTS,
    OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES,
    OPTIONAL_SCRAPY_RUNTIME_PACKAGES,
    REQUIRED_VERSION_FILES,
    SCRAPY_VERSION_METADATA_PACKAGES,
    STORAGE_RUNTIME_COLLECT_DATA_PACKAGES,
    UPDATER_HELPER_COLLECT_DATA_PACKAGES,
    UPDATER_HELPER_HIDDEN_IMPORTS,
    _publish_path,
    _staged_publication,
    build_portable_layout,
    copy_playwright_browser_cache,
    create_zip,
    main,
    mirror_latest_portable,
    parse_args,
    portable_build_lock,
    resolve_icon_path,
    resolve_playwright_browser_cache,
    validate_playwright_browser_payload,
    validate_portable_zip,
)
from src.app_version import APP_VERSION
from tests.helpers.temp_paths import workspace_tmpdir

pytestmark = pytest.mark.packaging


def _write_portable_tree(root: Path, *, exe_content: str = "exe") -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "Baluffo.exe").write_text(exe_content, encoding="utf-8")
    (root / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
    (root / "ship").mkdir(exist_ok=True)


def _write_playwright_browsers_json(package_dir: Path, *, revision: str = "1208") -> None:
    package_dir.mkdir(parents=True, exist_ok=True)
    (package_dir / "browsers.json").write_text(
        json.dumps(
            {
                "browsers": [
                    {
                        "name": "chromium-headless-shell",
                        "revision": revision,
                        "installByDefault": True,
                    },
                    {"name": "chromium", "revision": revision, "installByDefault": True},
                ]
            }
        ),
        encoding="utf-8",
    )


def test_portable_layout_wraps_ship_bundle_in_ship_folder() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:

        def fake_build_bundle(output_dir: Path, version: str) -> Path:
            ship_root = Path(output_dir)
            version_root = ship_root / "app" / "versions" / version
            tooling_root = ship_root / "src" / "ship"
            (version_root / "src" / "ship").mkdir(parents=True, exist_ok=True)
            (version_root / "data" / "contracts").mkdir(parents=True, exist_ok=True)
            tooling_root.mkdir(parents=True, exist_ok=True)
            (ship_root / "app").mkdir(parents=True, exist_ok=True)
            (ship_root / "run-site.ps1").write_text("", encoding="utf-8")
            (ship_root / "app" / "current.txt").write_text(f"{version}\n", encoding="utf-8")
            (version_root / "src" / "ship" / "runtime_launcher.py").write_text(
                "# runtime launcher\n",
                encoding="utf-8",
            )
            (version_root / "src" / "ship" / "desktop_update_shared.py").write_text(
                "# desktop update shared\n",
                encoding="utf-8",
            )
            (tooling_root / "runtime_launcher.py").write_text("# rl\n", encoding="utf-8")
            (tooling_root / "desktop_updater.py").write_text("# helper\n", encoding="utf-8")
            for rel_path in build_ship_bundle.APP_VERSION_CONTRACT_FILES:
                (version_root / "data" / rel_path).write_text(
                    json.dumps({"fixture": rel_path}),
                    encoding="utf-8",
                )
            return ship_root

        with (
            mock.patch.object(
                build_ship_bundle,
                "_resolve_packaged_sync_config",
                return_value=build_ship_bundle.PACKAGED_SYNC_CONFIG_TEMPLATE_PATH,
            ),
            mock.patch("scripts.build_portable_exe.build_bundle", side_effect=fake_build_bundle),
        ):
            output = build_portable_layout(Path(tmp) / "dist" / "baluffo-portable", "9.9.9")
        assert (output / "ship" / "app" / "current.txt").exists()
        assert (output / "ship" / "run-site.ps1").exists()
        assert (output / "ship" / "src" / "ship" / "runtime_launcher.py").exists()
        output_version_root = output / "ship" / "app" / "versions" / "9.9.9"
        assert (output_version_root / "src" / "ship" / "desktop_update_shared.py").exists()
        assert (output / "ship" / "src" / "ship" / "desktop_updater.py").exists()
        for rel_path in build_ship_bundle.APP_VERSION_CONTRACT_FILES:
            assert (output / "ship" / "app" / "versions" / "9.9.9" / "data" / rel_path).exists()


def test_create_zip_packages_portable_folder() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        (output / "ship").mkdir(parents=True, exist_ok=True)
        (output / "Baluffo.exe").write_text("exe", encoding="utf-8")
        (output / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
        archive = create_zip(output, version="1.0.0-test")
        assert archive.exists()
        assert archive.name == "baluffo-portable-1.0.0-test.zip"
        with ZipFile(archive, "r") as handle:
            names = set(handle.namelist())
        assert "Baluffo.exe" in names
        assert "BaluffoUpdater.exe" in names
        assert "ship/" in names


def test_create_zip_names_the_archive_from_the_contract_not_the_directory() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "portable-output"
        _write_portable_tree(output)

        archive = create_zip(output, version="1.0.0-test")

        assert archive == output.parent / "baluffo-portable-1.0.0-test.zip"


def test_mirror_latest_portable_replaces_stale_latest_artifact() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        latest = root / "_out" / "latest" / "build" / "portable"
        output.mkdir(parents=True, exist_ok=True)
        latest.mkdir(parents=True, exist_ok=True)
        (output / "Baluffo.exe").write_text("new exe", encoding="utf-8")
        (output / "BaluffoUpdater.exe").write_text("new helper", encoding="utf-8")
        (output / "ship").mkdir()
        (output / "ship" / "run-site.ps1").write_text("new ship", encoding="utf-8")
        (latest / "Baluffo.exe").write_text("old exe", encoding="utf-8")
        (latest / "old.txt").write_text("stale", encoding="utf-8")

        mirrored = mirror_latest_portable(output, latest)

        assert mirrored == latest.resolve()
        assert (latest / "Baluffo.exe").read_text(encoding="utf-8") == "new exe"
        assert (latest / "BaluffoUpdater.exe").read_text(encoding="utf-8") == "new helper"
        assert (latest / "ship" / "run-site.ps1").read_text(encoding="utf-8") == "new ship"
        assert not (latest / "old.txt").exists()


def test_create_zip_keeps_previous_archive_when_the_new_one_fails_validation() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        archive = output.parent / "baluffo-portable-1.0.0-test.zip"
        archive.write_bytes(b"previous archive")

        with mock.patch(
            "scripts.build_portable_exe.validate_portable_zip",
            side_effect=RuntimeError("archive truncated"),
        ):
            with pytest.raises(RuntimeError, match="archive truncated"):
                create_zip(output, version="1.0.0-test")

        assert archive.read_bytes() == b"previous archive"
        assert not list(archive.parent.glob(f".{archive.name}.tmp-*"))


def test_create_zip_publishes_only_after_the_new_archive_is_validated() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        archive = output.parent / "baluffo-portable-1.0.0-test.zip"
        archive.write_bytes(b"previous archive")
        observed: list[bytes] = []

        def fake_validate(staged: Path, *, output_dir: Path) -> None:
            observed.append(archive.read_bytes())
            validate_portable_zip(staged, output_dir=output_dir)

        with mock.patch(
            "scripts.build_portable_exe.validate_portable_zip", side_effect=fake_validate
        ):
            result = create_zip(output, version="1.0.0-test")

        assert observed == [b"previous archive"]
        assert result == archive.resolve()
        with ZipFile(result, "r") as handle:
            assert "Baluffo.exe" in handle.namelist()
        assert not list(archive.parent.glob(f".{archive.name}.tmp-*"))


def test_validate_portable_zip_rejects_a_corrupt_member() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        payload = b"baluffo-payload-marker"
        (output / "Baluffo.exe").write_bytes(payload)
        archive = output.parent / "corrupt.zip"
        with ZipFile(archive, "w", compression=ZIP_STORED) as handle:
            handle.write(output / "Baluffo.exe", "Baluffo.exe")
        data = bytearray(archive.read_bytes())
        offset = data.find(payload)
        assert offset > 0
        data[offset] ^= 0xFF
        archive.write_bytes(bytes(data))

        with pytest.raises(RuntimeError, match="corrupt entry Baluffo.exe"):
            validate_portable_zip(archive, output_dir=output)


def test_validate_portable_zip_rejects_a_truncated_archive() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        archive = create_zip(output, version="1.0.0-test")
        payload = archive.read_bytes()
        archive.write_bytes(payload[: len(payload) // 3])

        with pytest.raises(RuntimeError, match="not a readable ZIP"):
            validate_portable_zip(archive, output_dir=output)


def test_validate_portable_zip_rejects_archive_missing_payload_entries() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        archive = output.parent / "partial.zip"
        with ZipFile(archive, "w") as handle:
            handle.writestr("Baluffo.exe", "exe")

        with pytest.raises(RuntimeError, match="do not match"):
            validate_portable_zip(archive, output_dir=output)


def test_publish_path_replaces_directory_and_drops_the_previous_tree() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        target = root / "portable"
        target.mkdir()
        (target / "old.txt").write_text("old", encoding="utf-8")
        staging = root / ".portable.tmp-test"
        staging.mkdir()
        (staging / "new.txt").write_text("new", encoding="utf-8")

        _publish_path(staging, target)

        assert sorted(child.name for child in target.iterdir()) == ["new.txt"]
        assert not staging.exists()
        assert not list(root.glob(".portable.previous-*"))


def test_publish_path_restores_previous_directory_when_the_new_tree_cannot_be_renamed() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        target = root / "portable"
        target.mkdir()
        (target / "old.txt").write_text("old", encoding="utf-8")
        staging = root / ".portable.tmp-test"
        staging.mkdir()
        (staging / "new.txt").write_text("new", encoding="utf-8")
        original_replace = Path.replace

        def locked_new_tree(source: Path, target_path: Path) -> Path:
            if Path(source) == staging:
                raise PermissionError("locked")
            return original_replace(source, target_path)

        with (
            mock.patch("scripts.build_portable_exe.PUBLICATION_RENAME_DELAY_SECONDS", 0),
            mock.patch(
                "scripts.build_portable_exe.Path.replace",
                autospec=True,
                side_effect=locked_new_tree,
            ),
        ):
            with pytest.raises(RuntimeError, match="destination is locked"):
                _publish_path(staging, target)

        assert (target / "old.txt").read_text(encoding="utf-8") == "old"
        assert staging.is_dir()
        assert not list(root.glob(".portable.previous-*"))


def test_publish_path_recovers_previous_artifact_left_by_an_interrupted_swap() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        target = root / "portable"
        previous = root / ".portable.previous-crashed"
        previous.mkdir()
        (previous / "old.txt").write_text("old", encoding="utf-8")
        staging = root / ".portable.tmp-test"
        staging.mkdir()
        (staging / "new.txt").write_text("new", encoding="utf-8")
        original_replace = Path.replace

        def locked_new_tree(source: Path, target_path: Path) -> Path:
            if Path(source) == staging:
                raise PermissionError("locked")
            return original_replace(source, target_path)

        with (
            mock.patch("scripts.build_portable_exe.PUBLICATION_RENAME_DELAY_SECONDS", 0),
            mock.patch(
                "scripts.build_portable_exe.Path.replace",
                autospec=True,
                side_effect=locked_new_tree,
            ),
        ):
            with pytest.raises(RuntimeError, match="destination is locked"):
                _publish_path(staging, target)

        assert (target / "old.txt").read_text(encoding="utf-8") == "old"
        assert not list(root.glob(".portable.previous-*"))
        assert staging.is_dir()


def test_staged_publication_sweeps_old_staging_siblings_and_keeps_fresh_ones() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        target = root / "portable"
        target.mkdir()
        (target / "old.txt").write_text("old", encoding="utf-8")
        stale = root / ".portable.tmp-crashed"
        stale.mkdir()
        (stale / "junk.txt").write_text("junk", encoding="utf-8")
        fresh = root / ".portable.tmp-live"
        fresh.mkdir()
        (fresh / "work.txt").write_text("work", encoding="utf-8")
        old_time = time.time() - 7200
        os.utime(stale, (old_time, old_time))

        with _staged_publication(target) as staging:
            staging.mkdir()
            (staging / "new.txt").write_text("new", encoding="utf-8")
            # The publication's own staging tree can outlive the staleness age (a
            # copy paused for over an hour); the sweep must run before it exists.
            os.utime(staging, (old_time, old_time))

        assert not stale.exists()
        assert fresh.is_dir()
        assert (target / "new.txt").is_file()


def test_build_portable_layout_discards_stale_publication_siblings() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        crashed = root / "dist" / ".baluffo-portable.previous-crashed"
        crashed.mkdir(parents=True)
        (crashed / "old.exe").write_text("old", encoding="utf-8")
        old_time = time.time() - 7200
        os.utime(crashed, (old_time, old_time))
        fresh = root / "dist" / ".baluffo-portable.tmp-live"
        fresh.mkdir()
        (fresh / "work.exe").write_text("work", encoding="utf-8")

        with mock.patch("scripts.build_portable_exe.build_bundle") as bundle_mock:
            result = build_portable_layout(output, "9.9.9")

        assert result == output
        assert not crashed.exists()
        assert fresh.is_dir()
        assert output.is_dir()
        bundle_mock.assert_called_once()


def test_publish_path_restores_then_replaces_from_a_crash_state() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        target = root / "portable"
        previous = root / ".portable.previous-crashed"
        previous.mkdir()
        (previous / "old.txt").write_text("old", encoding="utf-8")
        staging = root / ".portable.tmp-test"
        staging.mkdir()
        (staging / "new.txt").write_text("new", encoding="utf-8")

        _publish_path(staging, target)

        assert sorted(child.name for child in target.iterdir()) == ["new.txt"]
        assert not list(root.glob(".portable.previous-*"))


def test_create_zip_refuses_a_payload_without_the_ship_bundle() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        output.mkdir(parents=True)
        (output / "Baluffo.exe").write_text("exe", encoding="utf-8")
        (output / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")

        with pytest.raises(RuntimeError, match="incomplete"):
            create_zip(output, version="1.0.0-test")


def test_main_holds_the_build_lock_across_zip_and_mirror() -> None:
    with workspace_tmpdir("build-portable-main-lock") as tmp:
        root = Path(tmp)
        output_dir = root / "dist" / "baluffo-portable"
        lock_path = root / "cache" / ".portable-build.lock"
        observed: list[str] = []

        def assert_lock_held(stage: str) -> None:
            with pytest.raises(RuntimeError, match="Another portable build is already running"):
                with portable_build_lock(lock_path=lock_path, timeout_seconds=0):
                    pass
            observed.append(stage)

        received: list[tuple[str, str]] = []

        def fake_build(**kwargs: object) -> tuple[Path, Path, dict[str, object]]:
            received.append(("build", str(kwargs.get("exe_name"))))
            return (output_dir / "BaluffoAlt.exe", output_dir / "BaluffoUpdater.exe", {})

        def fake_zip(*_args: object, **kwargs: object) -> Path:
            assert_lock_held("zip")
            received.append(("zip", str(kwargs.get("exe_name"))))
            return root / "archive.zip"

        def fake_mirror(*_args: object, **kwargs: object) -> Path:
            assert_lock_held("mirror")
            received.append(("mirror", str(kwargs.get("exe_name"))))
            return root / "latest"

        with (
            mock.patch(
                "sys.argv",
                [
                    "build_portable_exe.py",
                    "--output-dir",
                    str(output_dir),
                    "--exe-name",
                    "BaluffoAlt",
                ],
            ),
            mock.patch("scripts.build_portable_exe.ensure_required_python"),
            mock.patch(
                "scripts.build_portable_exe.portable_build_lock_path", return_value=lock_path
            ),
            mock.patch(
                "scripts.build_portable_exe._build_or_reuse_portable", side_effect=fake_build
            ),
            mock.patch("scripts.build_portable_exe.create_zip", side_effect=fake_zip),
            mock.patch(
                "scripts.build_portable_exe.mirror_latest_portable", side_effect=fake_mirror
            ),
        ):
            assert main() == 0

        assert observed == ["zip", "mirror"]
        assert received == [
            ("build", "BaluffoAlt"),
            ("zip", "BaluffoAlt"),
            ("mirror", "BaluffoAlt"),
        ]


def test_create_zip_and_mirror_accept_a_custom_executable_name() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        output.mkdir(parents=True)
        (output / "BaluffoAlt.exe").write_text("exe", encoding="utf-8")
        (output / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
        (output / "ship").mkdir()
        latest = root / "_out" / "latest" / "build" / "portable"

        archive = create_zip(output, version="1.0.0-test", exe_name="BaluffoAlt")
        mirrored = mirror_latest_portable(output, latest, exe_name="BaluffoAlt")

        with ZipFile(archive, "r") as handle:
            assert "BaluffoAlt.exe" in handle.namelist()
        assert (mirrored / "BaluffoAlt.exe").is_file()


def test_create_zip_refuses_an_empty_portable_output() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        output.mkdir(parents=True)

        with pytest.raises(RuntimeError, match="incomplete"):
            create_zip(output, version="1.0.0-test")

        assert not (output.parent / "baluffo-portable-1.0.0-test.zip").exists()


def test_mirror_latest_portable_keeps_previous_mirror_when_the_copy_fails() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        latest = root / "_out" / "latest" / "build" / "portable"
        _write_portable_tree(output, exe_content="new exe")
        latest.mkdir(parents=True)
        (latest / "Baluffo.exe").write_text("old exe", encoding="utf-8")
        (latest / "old.txt").write_text("stale", encoding="utf-8")

        with mock.patch(
            "scripts.build_portable_exe.shutil.copytree", side_effect=OSError("disk full")
        ):
            with pytest.raises(OSError, match="disk full"):
                mirror_latest_portable(output, latest)

        assert (latest / "Baluffo.exe").read_text(encoding="utf-8") == "old exe"
        assert (latest / "old.txt").is_file()
        assert not list(latest.parent.glob(".portable.tmp-*"))
        assert not list(latest.parent.glob(".portable.previous-*"))


def test_mirror_latest_portable_keeps_the_previous_mirror_visible_while_copying() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        latest = root / "_out" / "latest" / "build" / "portable"
        _write_portable_tree(output, exe_content="new exe")
        latest.mkdir(parents=True)
        (latest / "Baluffo.exe").write_text("old exe", encoding="utf-8")
        real_copytree = shutil.copytree
        observed: list[str] = []

        def spy_copytree(source: Path, target: Path, *args: Any, **kwargs: Any) -> Any:
            if Path(str(target)).name.startswith(".portable.tmp-"):
                observed.append((latest / "Baluffo.exe").read_text(encoding="utf-8"))
            return real_copytree(source, target, *args, **kwargs)

        with mock.patch("scripts.build_portable_exe.shutil.copytree", side_effect=spy_copytree):
            mirror_latest_portable(output, latest)

        assert observed == ["old exe"]
        assert (latest / "Baluffo.exe").read_text(encoding="utf-8") == "new exe"


def test_mirror_latest_portable_validates_the_staged_copy_before_publishing() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        latest = root / "_out" / "latest" / "build" / "portable"
        output.mkdir(parents=True)
        (output / "Baluffo.exe").write_text("new exe", encoding="utf-8")
        latest.mkdir(parents=True)
        (latest / "Baluffo.exe").write_text("old exe", encoding="utf-8")

        with pytest.raises(RuntimeError, match="failed validation before publication"):
            mirror_latest_portable(output, latest)

        assert (latest / "Baluffo.exe").read_text(encoding="utf-8") == "old exe"


def test_mirror_latest_portable_refuses_missing_executable() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        output.mkdir(parents=True, exist_ok=True)
        with pytest.raises(RuntimeError, match="Portable executable missing"):
            mirror_latest_portable(output, Path(tmp) / "_out" / "latest" / "build" / "portable")


def test_parse_args_defaults_to_shared_app_version() -> None:
    with mock.patch("sys.argv", ["build_portable_exe.py"]):
        args = parse_args()
    assert DEFAULT_BUNDLE_VERSION == APP_VERSION
    assert args.bundle_version == APP_VERSION


def test_portable_build_embeds_admin_root_html() -> None:
    assert "admin.html" in REQUIRED_VERSION_FILES


def test_resolve_icon_path_defaults_to_checked_in_favicon() -> None:
    icon_path = resolve_icon_path()
    assert icon_path == DEFAULT_ICON_PATH
    assert icon_path.exists()
    assert icon_path.suffix.lower() == ".ico"


def test_resolve_icon_path_rejects_missing_explicit_icon() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        missing_icon = Path(tmp) / "missing.ico"
        with pytest.raises(RuntimeError, match="Icon file not found"):
            resolve_icon_path(str(missing_icon))


def test_helper_hidden_imports_include_tkinter_progress_ui_modules() -> None:
    assert "encodings.idna" in UPDATER_HELPER_HIDDEN_IMPORTS
    assert "tkinter" in UPDATER_HELPER_HIDDEN_IMPORTS
    assert "tkinter.ttk" in UPDATER_HELPER_HIDDEN_IMPORTS
    assert {"src.shared.github_https", "src.shared.tls_https"} <= set(UPDATER_HELPER_HIDDEN_IMPORTS)


def test_main_runtime_hidden_imports_preserve_packaged_browser_fallback_support() -> None:
    assert "encodings.idna" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.admin_bridge" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "tkinter" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert {"src.shared.github_https", "src.shared.tls_https"} <= set(MAIN_RUNTIME_HIDDEN_IMPORTS)
    assert "src.local_data_store_attachments" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.local_data_store_backup" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.local_data_store_profiles" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.local_data_store_saved_jobs" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.local_data_store_shared" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.local_data_store_tracking" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "src.source_sync_runtime" in MAIN_RUNTIME_HIDDEN_IMPORTS
    assert "sqlite3" in MAIN_RUNTIME_HIDDEN_IMPORTS


def test_main_runtime_collect_all_packages_include_scrapy_runtime_when_available() -> None:
    assert MAIN_RUNTIME_COLLECT_ALL_PACKAGES == tuple(
        package_name
        for package_name in OPTIONAL_SCRAPY_RUNTIME_PACKAGES
        if package_name not in {"twisted", "queuelib"}
    )
    if OPTIONAL_SCRAPY_RUNTIME_PACKAGES:
        assert "scrapy" in OPTIONAL_SCRAPY_RUNTIME_PACKAGES
        assert "twisted" in OPTIONAL_SCRAPY_RUNTIME_PACKAGES
        assert "scrapy_playwright" in OPTIONAL_SCRAPY_RUNTIME_PACKAGES


def test_portable_build_collects_optional_github_tls_runtime_data() -> None:
    for package_name in OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES:
        assert package_name in MAIN_RUNTIME_COLLECT_DATA_PACKAGES
    assert UPDATER_HELPER_COLLECT_DATA_PACKAGES == OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES
    if OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES:
        assert "certifi" in OPTIONAL_GITHUB_TLS_RUNTIME_PACKAGES


def test_portable_build_collects_storage_migration_resources() -> None:
    assert STORAGE_RUNTIME_COLLECT_DATA_PACKAGES == ("src.storage",)
    assert "src.storage" in MAIN_RUNTIME_COLLECT_DATA_PACKAGES


def test_portable_build_collects_tldextract_suffix_snapshot_data() -> None:
    """The frozen build must bundle `tldextract`'s public-suffix snapshot.

    `tldextract.TLDExtract(suffix_list_urls=())` (used by
    `src/source_discovery/rebrand_detection.py`) loads `.tld_set_snapshot` from beside the
    package. PyInstaller only bundles a package's data files when `--collect-data` names it,
    so without this entry the frozen app raises `[Errno 2] .../_internal/tldextract/
    .tld_set_snapshot` on every `is_rebrand` call. Measured on the 2026-10-12 portable run:
    491 rows failed this way.
    """
    assert "tldextract" in MAIN_RUNTIME_COLLECT_DATA_PACKAGES


def test_tldextract_bundled_snapshot_exists_in_this_environment() -> None:
    """Ground truth for the above: the snapshot `--collect-data` is meant to ship exists.

    If tldextract's layout ever stops carrying `.tld_set_snapshot` beside the module, the
    collect-data entry no longer fixes anything and this must be noticed here, not on a box.
    """
    import tldextract

    snapshot = Path(tldextract.__file__).resolve().parent / ".tld_set_snapshot"
    assert snapshot.is_file(), f"tldextract snapshot missing at {snapshot}"


def test_pyinstaller_collect_data_for_tldextract_ships_the_snapshot() -> None:
    """The exact mechanism the fix relies on: PyInstaller maps the snapshot into `_internal`.

    Asserts the real hook output rather than re-stating our own constant, so a change in how
    PyInstaller resolves tldextract's data (or a tldextract release that drops the snapshot)
    fails here instead of silently shipping a broken build.
    """
    pytest.importorskip("PyInstaller")
    from PyInstaller.utils.hooks import collect_data_files

    collected = collect_data_files("tldextract")
    snapshot_entries = [entry for entry in collected if ".tld_set_snapshot" in entry[0]]
    assert snapshot_entries, f"collect_data_files('tldextract') yielded no snapshot: {collected}"
    source, destination = snapshot_entries[0]
    assert destination == "tldextract"
    assert Path(source).is_file()


def test_portable_build_excludes_test_only_pyinstaller_dependency_trees() -> None:
    expected_exclusions = {
        "twisted.trial.test",
        "twisted.trial._dist.test",
        "twisted.test",
        "twisted.internet.test",
        "twisted.python.test",
        "twisted.protocols.test",
        "twisted.conch.test",
        "twisted.application.test",
        "twisted.web.test",
        "twisted.words.test",
        "twisted._threads.test",
        "queuelib.tests",
        "pytest",
        "_pytest",
        "hypothesis",
        "hypothesis.strategies",
        "pydantic.v1._hypothesis_plugin",
        "hamcrest",
    }

    assert expected_exclusions.issubset(set(MAIN_RUNTIME_EXCLUDED_MODULES))


def test_portable_build_excludes_setuptools_boot_hook() -> None:
    """PyInstaller's setuptools runtime hook is the largest packaged-spawn cost.

    `pyi_rth_setuptools` imports `setuptools` before the entry script runs, which is the
    only importer of `setuptools` in this bundle. Excluding the modules removes the hook
    and roughly halves the frozen bridge child's boot; nothing in the packaged runtime
    imports setuptools or distutils.
    """
    excluded = set(MAIN_RUNTIME_EXCLUDED_MODULES)

    assert {"setuptools", "_distutils_hack"} <= excluded
    assert "tkinter" not in excluded


def test_portable_build_keeps_scrapy_runtime_collection() -> None:
    assert {"scrapy", "scrapy_playwright", "twisted"}.issubset(
        set(OPTIONAL_SCRAPY_RUNTIME_PACKAGES)
    )
    assert {"scrapy", "scrapy_playwright"}.issubset(set(MAIN_RUNTIME_COLLECT_ALL_PACKAGES))
    assert "twisted" not in MAIN_RUNTIME_COLLECT_ALL_PACKAGES
    assert "queuelib" not in MAIN_RUNTIME_COLLECT_ALL_PACKAGES
    assert {"scrapy", "scrapy_playwright", "twisted"}.issubset(set(MAIN_RUNTIME_HIDDEN_IMPORTS))


def test_portable_build_copies_scrapy_version_metadata() -> None:
    available = []
    for package_name in SCRAPY_VERSION_METADATA_PACKAGES:
        try:
            importlib.metadata.version(package_name)
        except importlib.metadata.PackageNotFoundError:
            continue
        available.append(package_name)

    assert set(available).issubset(set(MAIN_RUNTIME_COPY_METADATA_PACKAGES))
    for package_name in ("lxml", "Twisted"):
        if package_name in available:
            assert package_name in MAIN_RUNTIME_COPY_METADATA_PACKAGES


def test_portable_build_can_find_playwright_chromium_headless_shell_cache() -> None:
    if importlib.util.find_spec("playwright") is None:
        pytest.skip("playwright not installed")
    cache = resolve_playwright_browser_cache()
    if cache is None or not any(cache.glob("chromium_headless_shell-*")):
        pytest.skip("playwright chromium headless shell cache not installed")


def test_copy_playwright_browser_cache_embeds_only_required_headless_shell() -> None:
    with workspace_tmpdir("build-portable-playwright-cache") as tmp:
        root = Path(tmp)
        source = root / "ms-playwright"
        shell = (
            source
            / "chromium_headless_shell-1208"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        )
        shell.parent.mkdir(parents=True, exist_ok=True)
        shell.write_text("shell", encoding="utf-8")
        generated_log = shell.parent / "debug.log"
        generated_log.write_text("generated log", encoding="utf-8")
        (source / "chromium-1208" / "chrome-win64").mkdir(parents=True)
        (source / "chromium-1208" / "chrome-win64" / "chrome.exe").write_text(
            "full chromium",
            encoding="utf-8",
        )
        (source / "firefox-1509" / "firefox").mkdir(parents=True)
        (source / "firefox-1509" / "firefox" / "firefox.exe").write_text(
            "firefox",
            encoding="utf-8",
        )
        (source / "webkit-2248").mkdir()
        (source / "ffmpeg-1011").mkdir()
        (source / ".links").mkdir()
        (source / "mcp-chrome").mkdir()
        output = root / "portable"
        package_dir = output / "_internal" / "playwright" / "driver" / "package"
        _write_playwright_browsers_json(package_dir)

        target = copy_playwright_browser_cache(output, source_cache=source)

        assert target == package_dir / ".local-browsers"
        assert sorted(child.name for child in target.iterdir()) == ["chromium_headless_shell-1208"]
        assert (
            target
            / "chromium_headless_shell-1208"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        ).read_text(encoding="utf-8") == "shell"
        assert generated_log.exists()
        assert not (
            target / "chromium_headless_shell-1208" / "chrome-headless-shell-win64" / "debug.log"
        ).exists()
        assert not (target / "chromium-1208").exists()
        assert not (target / "firefox-1509").exists()
        assert not (target / "webkit-2248").exists()
        assert not (target / "ffmpeg-1011").exists()
        assert not (target / ".links").exists()
        assert not (target / "mcp-chrome").exists()


def test_copy_playwright_browser_cache_rejects_missing_required_headless_shell() -> None:
    with workspace_tmpdir("build-portable-playwright-cache") as tmp:
        root = Path(tmp)
        source = root / "ms-playwright"
        shell = (
            source
            / "chromium_headless_shell-9999"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        )
        shell.parent.mkdir(parents=True, exist_ok=True)
        shell.write_text("wrong revision", encoding="utf-8")
        package_dir = root / "portable" / "_internal" / "playwright" / "driver" / "package"
        _write_playwright_browsers_json(package_dir, revision="1208")

        with pytest.raises(RuntimeError, match="chromium_headless_shell-1208"):
            copy_playwright_browser_cache(root / "portable", source_cache=source)


def test_create_zip_rejects_extra_playwright_browser_payloads() -> None:
    with workspace_tmpdir("build-portable-playwright-cache") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        package_dir = output / "_internal" / "playwright" / "driver" / "package"
        _write_playwright_browsers_json(package_dir)
        required_shell = (
            package_dir
            / ".local-browsers"
            / "chromium_headless_shell-1208"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        )
        required_shell.parent.mkdir(parents=True, exist_ok=True)
        required_shell.write_text("shell", encoding="utf-8")
        (package_dir / ".local-browsers" / "chromium-1208").mkdir()

        with pytest.raises(RuntimeError, match="unexpected entries: chromium-1208"):
            create_zip(output, version="1.0.0-test")


def test_validate_playwright_browser_payload_rejects_generated_debug_log() -> None:
    with workspace_tmpdir("build-portable-playwright-cache") as tmp:
        root = Path(tmp)
        output = root / "portable"
        package_dir = output / "_internal" / "playwright" / "driver" / "package"
        _write_playwright_browsers_json(package_dir)
        required_shell = (
            package_dir
            / ".local-browsers"
            / "chromium_headless_shell-1208"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        )
        required_shell.parent.mkdir(parents=True, exist_ok=True)
        required_shell.write_text("shell", encoding="utf-8")
        (required_shell.parent / "debug.log").write_text("generated log", encoding="utf-8")

        with pytest.raises(RuntimeError, match="debug.log"):
            validate_playwright_browser_payload(output)


def test_validate_playwright_browser_payload_accepts_only_required_headless_shell() -> None:
    with workspace_tmpdir("build-portable-playwright-cache") as tmp:
        root = Path(tmp)
        output = root / "portable"
        package_dir = output / "_internal" / "playwright" / "driver" / "package"
        _write_playwright_browsers_json(package_dir)
        required_shell = (
            package_dir
            / ".local-browsers"
            / "chromium_headless_shell-1208"
            / "chrome-headless-shell-win64"
            / "chrome-headless-shell.exe"
        )
        required_shell.parent.mkdir(parents=True, exist_ok=True)
        required_shell.write_text("shell", encoding="utf-8")

        validate_playwright_browser_payload(output)


def test_updater_helper_does_not_inherit_main_scrapy_test_exclusions() -> None:
    assert "scrapy" not in UPDATER_HELPER_HIDDEN_IMPORTS
    assert "twisted" not in UPDATER_HELPER_HIDDEN_IMPORTS
    assert not set(MAIN_RUNTIME_EXCLUDED_MODULES).intersection(set(UPDATER_HELPER_HIDDEN_IMPORTS))


def test_helper_hidden_imports_omit_playwright_heavy_runtime_graph() -> None:
    assert "src.admin_bridge" not in UPDATER_HELPER_HIDDEN_IMPORTS
