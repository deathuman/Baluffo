"""Generated runtime files never enter the portable release payload."""

from __future__ import annotations

from pathlib import Path
from zipfile import ZipFile

import pytest

from scripts.build_portable_exe import (
    _copy_portable_tree,
    _store_cache_entry,
    create_zip,
    mirror_latest_portable,
    validate_portable_zip,
)
from tests.helpers.temp_paths import workspace_tmpdir

pytestmark = pytest.mark.packaging


def _write_portable_tree(root: Path) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "Baluffo.exe").write_text("exe", encoding="utf-8")
    (root / "BaluffoUpdater.exe").write_text("helper", encoding="utf-8")
    (root / "ship").mkdir(exist_ok=True)


def test_create_zip_leaves_generated_runtime_files_out_of_the_payload() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        generated = output / "ship" / "app" / "versions" / "1.0.0-test" / "packaging"
        generated.mkdir(parents=True)
        localkey = generated / "github-app-sync-config.localkey.json"
        localkey.write_text("{}", encoding="utf-8")

        archive = create_zip(output, version="1.0.0-test")

        with ZipFile(archive, "r") as handle:
            names = handle.namelist()
        assert "Baluffo.exe" in names
        assert not [name for name in names if name.endswith(".localkey.json")]
        validate_portable_zip(archive, output_dir=output)
        assert localkey.is_file()


def test_validate_portable_zip_accepts_a_tree_the_smoke_already_ran_in() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        generated = output / "ship" / "app" / "versions" / "1.0.0-test" / "packaging"
        generated.mkdir(parents=True)
        archive = create_zip(output, version="1.0.0-test")
        (generated / "github-app-sync-config.localkey.json").write_text("{}", encoding="utf-8")

        validate_portable_zip(archive, output_dir=output)


def test_validate_portable_zip_rejects_an_archive_that_ships_the_generated_key() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        output = Path(tmp) / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        key_name = "ship/app/versions/1.0.0-test/packaging/github-app-sync-config.localkey.json"
        (output / key_name).parent.mkdir(parents=True)
        (output / key_name).write_text("{}", encoding="utf-8")
        archive = output.parent / "baluffo-portable-test.zip"
        with ZipFile(archive, "w") as handle:
            handle.writestr("Baluffo.exe", "exe")
            handle.writestr(key_name, "{}")

        with pytest.raises(RuntimeError, match="unexpected"):
            validate_portable_zip(archive, output_dir=output)


def test_copy_portable_tree_leaves_generated_runtime_files_behind() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        source = root / "cache" / "portable"
        target = root / "dist" / "baluffo-portable"
        _write_portable_tree(source)
        generated = source / "ship" / "app" / "versions" / "1.0.0-test"
        generated.mkdir(parents=True)
        localkey = generated / "cache.localkey.json"
        localkey.write_text("{}", encoding="utf-8")

        _copy_portable_tree(source, target)

        assert (target / "Baluffo.exe").is_file()
        assert not list(target.rglob("*.localkey.json"))
        assert localkey.is_file()


def test_mirror_latest_portable_keeps_the_generated_key_out_of_the_mirror() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        latest = root / "_out" / "latest" / "build" / "portable"
        _write_portable_tree(output)
        generated = output / "ship" / "app" / "versions" / "1.0.0-test" / "packaging"
        generated.mkdir(parents=True)
        localkey = generated / "github-app-sync-config.localkey.json"
        localkey.write_text("{}", encoding="utf-8")

        mirrored = mirror_latest_portable(output, latest)

        assert mirrored == latest.resolve()
        assert (latest / "Baluffo.exe").is_file()
        assert not list(latest.rglob("*.localkey.json"))
        assert localkey.is_file()


def test_store_cache_entry_leaves_generated_runtime_files_out_of_the_cache() -> None:
    with workspace_tmpdir("build-portable-exe") as tmp:
        root = Path(tmp)
        output = root / "dist" / "baluffo-portable"
        _write_portable_tree(output)
        generated = output / "ship" / "app" / "versions" / "1.0.0-test" / "packaging"
        generated.mkdir(parents=True)
        (generated / "github-app-sync-config.localkey.json").write_text("{}", encoding="utf-8")

        entry = _store_cache_entry(
            output,
            fingerprint_payload={"fingerprint": "f" * 64, "inputs": {}},
            cache_root=root / "cache",
        )

        assert (entry / "portable" / "Baluffo.exe").is_file()
        assert not list(entry.rglob("*.localkey.json"))
