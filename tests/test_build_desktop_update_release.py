import base64
import json
from pathlib import Path
from unittest import mock

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from scripts.build_desktop_update_release import (
    build_manifest,
    load_committed_public_keys,
    load_private_key_bytes,
    parse_args,
    resolve_manifest_name,
    resolve_output_path,
)
from src.ship.desktop_update_manifest import verify_manifest_signature
from tests.helpers.temp_paths import workspace_tmpdir

_KEY = Ed25519PrivateKey.generate()
_KEY_ID = "desktop-ed25519-2026-04"
_KEY_B64 = base64.b64encode(_KEY.private_bytes_raw()).decode("ascii")
_PUBLIC_B64 = base64.b64encode(
    _KEY.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
).decode("ascii")


def _public_keys_file(root: Path, *, key_id: str = _KEY_ID, encoded: str = _PUBLIC_B64) -> Path:
    path = root / "desktop-update-public-keys.json"
    path.write_text(json.dumps({key_id: encoded}), encoding="utf-8")
    return path


def test_parse_args_defaults_to_current_app_version() -> None:
    with mock.patch("sys.argv", ["build_desktop_update_release.py"]):
        args = parse_args()
    assert str(args.version).strip()
    assert str(args.output) == ""
    assert str(args.portable_zip) == ""
    assert str(args.ship_zip) == ""
    assert str(args.artifact) == ""
    assert str(args.artifact_kind) == "zip"
    version = str(args.version).strip()
    assert resolve_manifest_name(args, version) == "baluffo-desktop-update-manifest.json"
    assert resolve_output_path(args, version).name == "baluffo-desktop-update-manifest.json"


def test_appimage_manifest_uses_the_linux_asset_and_the_appimage_artifact() -> None:
    with workspace_tmpdir("desktop-update-release-appimage") as tmp:
        appimage = Path(tmp) / "Baluffo-1.2.3-x86_64.AppImage"
        appimage.write_text("appimage", encoding="utf-8")
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--artifact",
                str(appimage),
                "--artifact-kind",
                "appimage",
                "--github-repo",
                "owner/repo",
                "--key-id",
                "desktop-ed25519-2026-01",
                "--private-key-b64",
                base64.b64encode(b"x" * 32).decode("ascii"),
                "--allow-uncommitted-key",
            ]
        )

        with mock.patch(
            "scripts.build_desktop_update_release.sign_manifest", return_value="signed-manifest"
        ):
            manifest = build_manifest(args)

        version = str(args.version).strip()
        assert resolve_manifest_name(args, version) == "baluffo-desktop-update-manifest-linux.json"
        assert (
            resolve_output_path(args, version).name == "baluffo-desktop-update-manifest-linux.json"
        )
        assert manifest["portable_artifact"]["url"] == (
            "https://github.com/owner/repo/releases/download/v1.2.3/Baluffo-1.2.3-x86_64.AppImage"
        )
        assert int(manifest["portable_artifact"]["size_bytes"]) == int(appimage.stat().st_size)
        assert "ship_recovery_artifact" not in manifest


def test_build_manifest_derives_release_urls_and_signs_payload() -> None:
    with workspace_tmpdir("desktop-update-release") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        ship_zip = root / "dist" / "baluffo-ship-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")
        ship_zip.write_text("ship", encoding="utf-8")
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--ship-zip",
                str(ship_zip),
                "--github-repo",
                "owner/repo",
                "--key-id",
                "desktop-ed25519-2026-01",
                "--private-key-b64",
                base64.b64encode(b"x" * 32).decode("ascii"),
                "--allow-uncommitted-key",
                "--migration-step",
                "backup_v2",
                "--rollback-allowed",
            ]
        )

        with mock.patch(
            "scripts.build_desktop_update_release.sign_manifest", return_value="signed-manifest"
        ):
            manifest = build_manifest(args)

        assert manifest["schema_version"] == 1
        assert manifest["key_id"] == "desktop-ed25519-2026-01"
        assert manifest["version"] == "1.2.3"
        assert manifest["rollback_allowed"] is True
        assert manifest["migration_plan"] == ["backup_v2"]
        assert manifest["signature"] == "signed-manifest"
        assert manifest["release_notes_url"] == "https://github.com/owner/repo/releases/tag/v1.2.3"
        assert manifest["portable_artifact"]["url"] == (
            "https://github.com/owner/repo/releases/download/v1.2.3/baluffo-portable-1.2.3.zip"
        )
        assert manifest["ship_recovery_artifact"]["url"] == (
            "https://github.com/owner/repo/releases/download/v1.2.3/baluffo-ship-1.2.3.zip"
        )
        assert int(manifest["portable_artifact"]["size_bytes"]) == int(portable_zip.stat().st_size)
        assert len(str(manifest["portable_artifact"]["sha256"])) == 64


def test_build_manifest_requires_portable_release_url_without_repo() -> None:
    with workspace_tmpdir("desktop-update-release") as tmp:
        portable_zip = Path(tmp) / "baluffo-portable-1.2.3.zip"
        portable_zip.write_text("portable", encoding="utf-8")
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--ship-zip",
                "",
                "--key-id",
                "desktop-ed25519-2026-01",
                "--private-key-b64",
                base64.b64encode(b"x" * 32).decode("ascii"),
                "--allow-uncommitted-key",
            ]
        )

        with mock.patch(
            "scripts.build_desktop_update_release.sign_manifest", return_value="signed-manifest"
        ):
            try:
                build_manifest(args)
            except RuntimeError as exc:
                assert "Portable release URL is required" in str(exc)
            else:
                raise AssertionError(
                    "build_manifest should require a portable release URL when no repo is provided."
                )


def test_load_private_key_bytes_reports_malformed_base64() -> None:
    args = parse_args(["--private-key-b64", "abc", "--key-id", "desktop-ed25519-2026-01"])

    with pytest.raises(RuntimeError, match="base64-encoded raw Ed25519 bytes") as exc_info:
        load_private_key_bytes(args)

    assert exc_info.value.__cause__ is not None


def test_load_private_key_bytes_does_not_hide_unexpected_decoder_failure() -> None:
    args = parse_args(["--private-key-b64", "abc", "--key-id", "desktop-ed25519-2026-01"])

    with (
        mock.patch(
            "scripts.build_desktop_update_release.base64.b64decode",
            side_effect=AssertionError("unexpected decoder bug"),
        ),
        pytest.raises(AssertionError, match="unexpected decoder bug"),
    ):
        load_private_key_bytes(args)


def test_build_manifest_uses_versioned_default_portable_zip_and_omits_ship_by_default() -> None:
    with workspace_tmpdir("desktop-update-release") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")

        with mock.patch("scripts.build_desktop_update_release.ROOT", root):
            args = parse_args(
                [
                    "--version",
                    "1.2.3",
                    "--github-repo",
                    "owner/repo",
                    "--key-id",
                    "desktop-ed25519-2026-01",
                    "--private-key-b64",
                    base64.b64encode(b"x" * 32).decode("ascii"),
                    "--allow-uncommitted-key",
                ]
            )

            with mock.patch(
                "scripts.build_desktop_update_release.sign_manifest", return_value="signed-manifest"
            ):
                manifest = build_manifest(args)

        assert manifest["version"] == "1.2.3"
        assert manifest["portable_artifact"]["url"] == (
            "https://github.com/owner/repo/releases/download/v1.2.3/baluffo-portable-1.2.3.zip"
        )
        assert "ship_recovery_artifact" not in manifest


def test_a_matching_signing_key_signs_a_verifiable_manifest() -> None:
    """The shipped key verifies the manifest the release signs."""
    with workspace_tmpdir("desktop-update-release-key") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")
        public_keys = _public_keys_file(root)
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--github-repo",
                "owner/repo",
                "--key-id",
                _KEY_ID,
                "--private-key-b64",
                _KEY_B64,
                "--public-keys",
                str(public_keys),
            ]
        )

        manifest = build_manifest(args)

        verify_manifest_signature(
            manifest,
            public_keys=load_committed_public_keys(public_keys),
        )


def test_an_unknown_key_id_fails_before_signing() -> None:
    with workspace_tmpdir("desktop-update-release-key") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--github-repo",
                "owner/repo",
                "--key-id",
                "desktop-ed25519-wrong",
                "--private-key-b64",
                _KEY_B64,
                "--public-keys",
                str(_public_keys_file(root)),
            ]
        )

        with pytest.raises(RuntimeError, match="is not in packaging/"):
            build_manifest(args)


def test_a_private_key_that_does_not_match_the_committed_public_key_fails() -> None:
    with workspace_tmpdir("desktop-update-release-key") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")
        other = Ed25519PrivateKey.generate()
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--github-repo",
                "owner/repo",
                "--key-id",
                _KEY_ID,
                "--private-key-b64",
                base64.b64encode(other.private_bytes_raw()).decode("ascii"),
                "--public-keys",
                str(_public_keys_file(root)),
            ]
        )

        with pytest.raises(RuntimeError, match="does not match the committed public key"):
            build_manifest(args)


def test_the_uncommitted_key_flag_is_the_only_way_past_the_check() -> None:
    with workspace_tmpdir("desktop-update-release-key") as tmp:
        root = Path(tmp)
        portable_zip = root / "dist" / "baluffo-portable-1.2.3.zip"
        portable_zip.parent.mkdir(parents=True, exist_ok=True)
        portable_zip.write_text("portable", encoding="utf-8")
        args = parse_args(
            [
                "--version",
                "1.2.3",
                "--portable-zip",
                str(portable_zip),
                "--github-repo",
                "owner/repo",
                "--key-id",
                "desktop-ed25519-ci",
                "--private-key-b64",
                _KEY_B64,
                "--public-keys",
                str(_public_keys_file(root)),
                "--allow-uncommitted-key",
            ]
        )

        with mock.patch(
            "scripts.build_desktop_update_release.sign_manifest", return_value="signed-manifest"
        ):
            manifest = build_manifest(args)

        assert manifest["key_id"] == "desktop-ed25519-ci"


def test_the_committed_key_file_is_the_shipped_one() -> None:
    """The repo's committed key set is exactly what a release must sign with."""
    committed = load_committed_public_keys()
    assert set(committed) == {_KEY_ID}
    assert len(committed[_KEY_ID]) == 32


def test_check_signing_key_reports_an_unreadable_key_file() -> None:
    with workspace_tmpdir("desktop-update-release-key") as tmp:
        with pytest.raises(RuntimeError, match="are missing"):
            load_committed_public_keys(Path(tmp) / "absent.json")
