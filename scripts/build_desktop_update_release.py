#!/usr/bin/env python3
"""Build and sign the desktop update manifest for a portable Baluffo release."""

from __future__ import annotations

import argparse
import base64
import binascii
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.app_version import APP_VERSION
from src.python_version_guard import ensure_required_python
from src.ship.desktop_update_manifest import (
    DESKTOP_UPDATE_SCHEMA_VERSION,
    DESKTOP_UPDATER_VERSION,
    Ed25519SigningClass,
    sign_manifest,
)
from src.ship.desktop_update_shared import (
    compute_sha256,
    iso_now,
)
from tools.resolve_release_assets import channel_assets

DEFAULT_PRIVATE_KEY_ENV = "BALUFFO_DESKTOP_UPDATE_PRIVATE_KEY_B64"
DEFAULT_KEY_ID_ENV = "BALUFFO_DESKTOP_UPDATE_KEY_ID"
DEFAULT_GITHUB_REPO_ENV = "BALUFFO_DESKTOP_UPDATE_REPO"
DEFAULT_DATA_SCHEMA_VERSION = "2"
DEFAULT_PUBLIC_KEYS_PATH = ROOT / "packaging" / "desktop-update-public-keys.json"


def _resolve_version(args: argparse.Namespace) -> str:
    return str(args.version or APP_VERSION).strip() or APP_VERSION


def _default_release_tag(version: str) -> str:
    normalized = str(version or "").strip()
    return normalized if normalized.startswith("v") else f"v{normalized}"


def _artifact_payload(path: Path, url: str) -> dict[str, Any]:
    resolved = Path(path).expanduser().resolve()
    return {
        "url": str(url),
        "sha256": compute_sha256(resolved),
        "size_bytes": int(resolved.stat().st_size),
    }


def _derive_release_url(repo: str, tag: str, filename: str) -> str:
    normalized_repo = str(repo or "").strip().strip("/")
    normalized_tag = str(tag or "").strip()
    normalized_filename = str(filename or "").strip()
    if not normalized_repo or not normalized_tag or not normalized_filename:
        raise ValueError("GitHub release URL derivation requires repo, tag, and filename.")
    return f"https://github.com/{normalized_repo}/releases/download/{normalized_tag}/{normalized_filename}"


def _derive_release_notes_url(repo: str, tag: str) -> str:
    normalized_repo = str(repo or "").strip().strip("/")
    normalized_tag = str(tag or "").strip()
    if not normalized_repo or not normalized_tag:
        raise ValueError("GitHub release notes URL derivation requires repo and tag.")
    return f"https://github.com/{normalized_repo}/releases/tag/{normalized_tag}"


def load_private_key_bytes(args: argparse.Namespace) -> bytes:
    private_key_b64 = str(args.private_key_b64 or "").strip()
    if not private_key_b64:
        env_name = (
            str(args.private_key_env or DEFAULT_PRIVATE_KEY_ENV).strip() or DEFAULT_PRIVATE_KEY_ENV
        )
        private_key_b64 = str(__import__("os").environ.get(env_name) or "").strip()
    if not private_key_b64 and args.private_key_file:
        private_key_b64 = (
            Path(args.private_key_file).expanduser().resolve().read_text(encoding="utf-8").strip()
        )
    if not private_key_b64:
        raise RuntimeError(
            "Desktop update private key is required. Provide --private-key-b64, --private-key-file, "
            f"or set {args.private_key_env or DEFAULT_PRIVATE_KEY_ENV}."
        )
    try:
        return base64.b64decode(private_key_b64)
    except (binascii.Error, ValueError) as exc:
        raise RuntimeError(
            "Desktop update private key must be base64-encoded raw Ed25519 bytes."
        ) from exc


def load_committed_public_keys(path: Path | None = None) -> dict[str, bytes]:
    """The update public keys shipped in the app, keyed by id (raw Ed25519 bytes)."""
    resolved = Path(path).expanduser().resolve() if path is not None else DEFAULT_PUBLIC_KEYS_PATH
    try:
        payload = json.loads(resolved.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise RuntimeError(f"Committed desktop update public keys are missing: {resolved}") from exc
    except (OSError, ValueError) as exc:
        raise RuntimeError(
            f"Committed desktop update public keys are unreadable: {resolved}: {exc}"
        ) from exc
    if not isinstance(payload, dict):
        raise RuntimeError(
            f"Committed desktop update public keys must be a JSON object: {resolved}"
        )
    keys: dict[str, bytes] = {}
    for key_id, encoded in payload.items():
        try:
            keys[str(key_id)] = base64.b64decode(str(encoded))
        except (binascii.Error, ValueError) as exc:
            raise RuntimeError(
                f"Committed desktop update public key {key_id!r} is not valid base64."
            ) from exc
    return keys


def public_key_bytes_from_private_key(private_key_bytes: bytes) -> bytes:
    if Ed25519SigningClass is None:
        raise RuntimeError("Ed25519 signing is unavailable in this runtime.")
    key = Ed25519SigningClass.from_private_bytes(private_key_bytes)
    public_bytes: bytes = key.public_key().public_bytes_raw()
    return public_bytes


def check_signing_key_matches_committed(
    *,
    key_id: str,
    private_key_bytes: bytes,
    public_keys: dict[str, bytes],
) -> None:
    """Refuse to sign with a key the shipped app will not verify.

    The release workflow used to cross-check only that the signing secrets were
    non-empty, while the embedded key set carries exactly one id. A wrong key id
    therefore produced a manifest no client can verify, and the release only found
    out after it was public and its tag immutable. Deriving the public half here
    fails the build before any asset is uploaded.
    """
    committed = public_keys.get(key_id)
    if committed is None:
        raise RuntimeError(
            f"Desktop update key id {key_id!r} is not in packaging/"
            "desktop-update-public-keys.json; a shipped client could not verify it."
        )
    if public_key_bytes_from_private_key(private_key_bytes) != committed:
        raise RuntimeError(
            "The desktop update private key does not match the committed public key "
            f"for {key_id!r}."
        )


def build_manifest(args: argparse.Namespace) -> dict[str, Any]:
    version = _resolve_version(args)
    release_tag = str(args.release_tag or _default_release_tag(version)).strip()
    repo = str(args.github_repo or "").strip()
    key_id = str(args.key_id or "").strip()
    if not key_id:
        env_name = str(args.key_id_env or DEFAULT_KEY_ID_ENV).strip() or DEFAULT_KEY_ID_ENV
        key_id = str(__import__("os").environ.get(env_name) or "").strip()
    if not key_id:
        raise RuntimeError("Desktop update manifest key id is required.")
    private_key_bytes = load_private_key_bytes(args)
    if not bool(getattr(args, "allow_uncommitted_key", False)):
        public_keys_path = str(getattr(args, "public_keys", "") or "").strip()
        check_signing_key_matches_committed(
            key_id=key_id,
            private_key_bytes=private_key_bytes,
            public_keys=load_committed_public_keys(
                Path(public_keys_path).expanduser() if public_keys_path else None
            ),
        )

    # `portable_artifact` names the artifact this platform replaces: the Windows
    # portable ZIP, or the Linux AppImage. The key stays the same so an older
    # client can still read a manifest written for its channel.
    artifact_arg = str(getattr(args, "artifact", "") or "").strip()
    portable_zip_arg = artifact_arg or str(args.portable_zip or "").strip()
    portable_zip = (
        Path(portable_zip_arg).expanduser().resolve()
        if portable_zip_arg
        else (ROOT / "dist" / channel_assets("windows", version)[0]).resolve()
    )
    if not portable_zip.is_file():
        raise RuntimeError(f"Desktop update artifact not found: {portable_zip}")
    ship_zip_arg = str(args.ship_zip or "").strip()
    ship_zip = Path(ship_zip_arg).expanduser().resolve() if ship_zip_arg else None
    if ship_zip is not None and not ship_zip.is_file():
        raise RuntimeError(f"Ship ZIP not found: {ship_zip}")

    portable_url = str(args.portable_url or "").strip()
    ship_url = str(args.ship_url or "").strip()
    release_notes_url = str(args.release_notes_url or "").strip()
    if repo:
        portable_url = portable_url or _derive_release_url(repo, release_tag, portable_zip.name)
        if ship_zip is not None:
            ship_url = ship_url or _derive_release_url(repo, release_tag, ship_zip.name)
        release_notes_url = release_notes_url or _derive_release_notes_url(repo, release_tag)
    if not portable_url:
        raise RuntimeError("Portable release URL is required.")
    if ship_zip is not None and not ship_url:
        raise RuntimeError("Ship recovery ZIP URL is required when --ship-zip is provided.")

    manifest: dict[str, Any] = {
        "schema_version": DESKTOP_UPDATE_SCHEMA_VERSION,
        "key_id": key_id,
        "channel": "stable",
        "version": version,
        "published_at": str(args.published_at or iso_now()),
        "release_notes_url": release_notes_url,
        "min_desktop_updater_version": str(
            args.min_desktop_updater_version or DESKTOP_UPDATER_VERSION
        ).strip(),
        "min_supported_current_version": str(args.min_supported_current_version or "0.0.0").strip(),
        "data_schema_version": str(args.data_schema_version or DEFAULT_DATA_SCHEMA_VERSION).strip(),
        "rollback_allowed": bool(args.rollback_allowed),
        "portable_artifact": _artifact_payload(portable_zip, portable_url),
        "migration_plan": list(args.migration_plan or []),
    }
    if ship_zip is not None:
        manifest["ship_recovery_artifact"] = _artifact_payload(ship_zip, ship_url)
    manifest["signature"] = sign_manifest(manifest, private_key_bytes)
    return manifest


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build a signed desktop update manifest for a GitHub release."
    )
    parser.add_argument("--version", default=APP_VERSION)
    parser.add_argument("--artifact", default="", help="Artifact this platform installs from.")
    parser.add_argument("--portable-zip", default="")
    parser.add_argument("--ship-zip", default="")
    parser.add_argument(
        "--artifact-kind",
        choices=("zip", "appimage"),
        default="zip",
        help="Asset family the manifest is written for (selects its default name).",
    )
    parser.add_argument(
        "--manifest-name",
        default="",
        help="Manifest asset name; defaults to the Windows or Linux manifest.",
    )
    parser.add_argument("--output", default="")
    parser.add_argument("--release-tag", default="")
    parser.add_argument(
        "--github-repo", default=__import__("os").environ.get(DEFAULT_GITHUB_REPO_ENV, "")
    )
    parser.add_argument("--portable-url", default="")
    parser.add_argument("--ship-url", default="")
    parser.add_argument("--release-notes-url", default="")
    parser.add_argument("--published-at", default="")
    parser.add_argument("--key-id", default="")
    parser.add_argument("--key-id-env", default=DEFAULT_KEY_ID_ENV)
    parser.add_argument("--private-key-b64", default="")
    parser.add_argument("--private-key-file", default="")
    parser.add_argument("--private-key-env", default=DEFAULT_PRIVATE_KEY_ENV)
    parser.add_argument(
        "--public-keys",
        default="",
        help=(
            "Committed update public-key file (default: packaging/desktop-update-public-keys.json)."
        ),
    )
    parser.add_argument(
        "--allow-uncommitted-key",
        action="store_true",
        help=(
            "Sign with a key id that is not in the committed public-key file. CI preview "
            "builds only: a release manifest signed this way cannot be verified by a "
            "shipped client."
        ),
    )
    parser.add_argument("--min-desktop-updater-version", default=DESKTOP_UPDATER_VERSION)
    parser.add_argument("--min-supported-current-version", default="0.0.0")
    parser.add_argument("--data-schema-version", default=DEFAULT_DATA_SCHEMA_VERSION)
    parser.add_argument("--rollback-allowed", action="store_true")
    parser.add_argument("--migration-step", dest="migration_plan", action="append", default=[])
    return parser.parse_args(argv)


def resolve_manifest_name(args: argparse.Namespace, version: str) -> str:
    explicit = str(getattr(args, "manifest_name", "") or "").strip()
    if explicit:
        return explicit
    if str(getattr(args, "artifact_kind", "") or "").strip().lower() == "appimage":
        return channel_assets("linux", version)[1]
    return channel_assets("windows", version)[2]


def resolve_output_path(args: argparse.Namespace, version: str) -> Path:
    explicit = str(getattr(args, "output", "") or "").strip()
    if explicit:
        return Path(explicit).expanduser().resolve()
    return (ROOT / "dist" / resolve_manifest_name(args, version)).resolve()


def main(argv: list[str] | None = None) -> int:
    ensure_required_python()
    args = parse_args(argv)
    version = _resolve_version(args)
    manifest = build_manifest(args)
    output_path = resolve_output_path(args, version)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(str(output_path))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
