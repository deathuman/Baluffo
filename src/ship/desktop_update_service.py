"""Desktop update service implementation behind the root compatibility facade.

AI boundary owns: desktop update service state machine, release checks, download, and install handoff orchestration.
AI boundary implement in: this file for update service behavior; manifest helpers and state persistence stay in sibling leaves.
AI boundary search before contracts: desktop update facade, updater helper, packaged update rehearsal, and update tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused desktop update tests.
"""

from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from src.app_version import get_app_version
from src.shared.coerce import as_dict as _as_dict
from src.shared.coerce import as_list as _as_list
from src.shared.utils import parse_iso
from src.ship.desktop_artifact_paths import (
    DesktopArtifact,
    desktop_artifact,
)
from src.ship.desktop_update_manifest import DEFAULT_RELEASE_CHECK_THROTTLE_SECONDS
from src.ship.desktop_update_shared import (
    DesktopUpdatePaths,
    compute_sha256,
    desktop_update_install_supported,
    desktop_update_public_key_candidate_paths,
    download_file,
    fetch_json,
    install_stage_label,
    iso_now,
    load_desktop_update_public_keys,
    platform_unsupported_status,
    read_desktop_session_state,
    resolve_desktop_session_root,
    resolve_github_api_base,
    resolve_release_repo,
    terminal_install_stage,
    validate_desktop_manifest,
    verify_manifest_signature,
    write_json_atomic,
)
from src.ship.desktop_update_state import (
    ARTIFACT_VERIFY_BUDGET_MS,
    INSTALL_WRITE_PHASE,
    _cached_release_notes,
    _cached_release_notes_history,
    _failure_result,
    _handoff_status_pending,
    _manifest_to_status,
    _normalize_installed_status,
    _normalize_release_notes_entry,
    _normalize_release_notes_history,
    _normalize_release_notes_payload,
    _portable_artifact_name,
    _reconcile_downloaded_artifact_status,
    _reconcile_handoff_status,
    _retryable_install_status,
    _stale_download_failed_status,
    clear_handoff_diagnostics,
    clear_handoff_request,
    clear_install_plan,
    clear_staged_helper,
    clear_success_marker,
    load_status,
    read_cached_manifest,
    save_status,
    warm_artifact_sha256,
    write_handoff_diagnostics,
)


def _as_bytes_dict(value: Any) -> dict[str, bytes]:
    return (
        {str(key): item for key, item in value.items() if isinstance(item, bytes)}
        if isinstance(value, dict)
        else {}
    )


def _release_identity(release: dict[str, Any]) -> str:
    return (
        str(release.get("id") or "").strip()
        or str(release.get("tag_name") or release.get("releaseTag") or "").strip()
        or str(release.get("html_url") or release.get("releaseNotesUrl") or "").strip()
    )


def _merge_release_notes_history(
    latest_entry: dict[str, str],
    history: list[dict[str, str]],
) -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    seen: set[str] = set()
    for entry in [latest_entry, *history]:
        key = (
            entry.get("releaseTag")
            or entry.get("releaseVersion")
            or entry.get("releaseNotesUrl")
            or entry.get("releaseNotesTitle")
        )
        if key and key in seen:
            continue
        if key:
            seen.add(key)
        entries.append(dict(entry))
    return entries


class DesktopUpdateService:
    """App-side desktop updater state, fetch, download, and helper handoff service."""

    def __init__(
        self,
        *,
        data_dir: Path,
        install_root: Path | None = None,
        ship_root: Path | None = None,
        current_version_getter: Callable[[], str] | None = None,
    ) -> None:
        env_install_root = str(os.environ.get("BALUFFO_INSTALL_ROOT") or "").strip()
        env_ship_root = str(os.environ.get("BALUFFO_SHIP_ROOT") or "").strip()
        self.paths = DesktopUpdatePaths.from_data_dir(
            data_dir,
            install_root=install_root or (Path(env_install_root) if env_install_root else None),
            ship_root=ship_root or (Path(env_ship_root) if env_ship_root else None),
        )
        self._current_version_getter = current_version_getter or get_app_version
        self._lock = threading.RLock()
        self._download_thread: Any | None = None
        self._stable_releases: list[dict[str, Any]] = []

    def current_version(self) -> str:
        return str(self._current_version_getter() or get_app_version()).strip()

    def _download_worker_alive_locked(self) -> bool:
        return self._download_thread is not None and self._download_thread.is_alive()

    def _load_cached_manifest_parts(
        self,
        *,
        cached_manifest: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, str], list[dict[str, str]]]:
        cached = (
            dict(cached_manifest)
            if isinstance(cached_manifest, dict)
            else read_cached_manifest(self.paths)
        )
        manifest = _as_dict(cached.get("manifest"))
        release_notes = _cached_release_notes(
            cached,
            target_version=str(manifest.get("version") or "").strip(),
            manifest_url=str(manifest.get("release_notes_url") or "").strip(),
        )
        release_notes_history = _cached_release_notes_history(cached)
        return dict(cached), manifest, dict(release_notes), list(release_notes_history)

    def _reconcile_status_locked(
        self,
        *,
        status: dict[str, Any] | None = None,
        cached_manifest: dict[str, Any] | None = None,
        manifest: dict[str, Any] | None = None,
        verify_budget_ms: int | None = None,
    ) -> dict[str, Any]:
        current_version = self.current_version()
        existing = (
            dict(status)
            if isinstance(status, dict)
            else load_status(self.paths, current_version=current_version)
        )
        existing, _credible_handoff_plan, _stale_handoff = _reconcile_handoff_status(
            self.paths,
            existing,
        )
        terminal_stage = terminal_install_stage(
            existing.get("installState"),
            existing.get("installStage"),
        )
        terminal_error = str(existing.get("lastError") or "")
        (
            cached,
            cached_manifest_payload,
            release_notes,
            release_notes_history,
        ) = self._load_cached_manifest_parts(cached_manifest=cached_manifest)
        manifest_payload = (
            dict(manifest) if isinstance(manifest, dict) else dict(cached_manifest_payload)
        )
        next_status = dict(existing)
        if manifest_payload:
            next_status = _manifest_to_status(
                current_version=current_version,
                manifest=manifest_payload,
                existing=next_status,
                release_notes=release_notes,
                release_notes_history=release_notes_history,
            )
            next_status = _reconcile_downloaded_artifact_status(
                paths=self.paths,
                manifest=manifest_payload,
                status=next_status,
                verify_budget_ms=verify_budget_ms,
                current_version=current_version,
            )
            if (
                str(existing.get("downloadState") or "").strip().lower() == "downloading"
                and str(next_status.get("downloadState") or "").strip().lower() != "downloaded"
                and not self._download_worker_alive_locked()
            ):
                next_status = _stale_download_failed_status(
                    next_status,
                    message="The previous update download stopped before it finished. Download the update again.",
                )
        elif (
            str(existing.get("downloadState") or "").strip().lower() == "downloading"
            and not self._download_worker_alive_locked()
        ):
            next_status = _stale_download_failed_status(
                next_status,
                message="The previous update download stopped before it finished. Check for updates and try again.",
            )
        next_status, _credible_handoff_plan, _stale_handoff = _reconcile_handoff_status(
            self.paths,
            next_status,
        )
        next_status = _normalize_installed_status(next_status, current_version=current_version)
        if not (
            next_status.get("releaseNotesUrl")
            or next_status.get("releaseNotesTitle")
            or next_status.get("releaseNotesBody")
            or next_status.get("releaseNotesPublishedAt")
        ):
            next_status.update(release_notes)
        if not next_status.get("releaseNotesHistory") and release_notes_history:
            next_status["releaseNotesHistory"] = release_notes_history
        if not desktop_update_install_supported():
            next_status = platform_unsupported_status(next_status)
        if terminal_stage:
            # A manifest that now looks current must not erase the terminal
            # install failure and offer an install the helper will refuse.
            next_status.update(
                {
                    "installState": "failed",
                    "installStage": terminal_stage,
                    "installStageLabel": install_stage_label("failed", terminal_stage),
                    "lastError": terminal_error,
                }
            )
        next_status["repairAvailable"] = self._repair_available(
            next_status, cached_manifest_payload
        )
        if next_status != existing:
            return _as_dict(save_status(self.paths, next_status))
        return dict(next_status)

    def _download_failure_locked(
        self,
        *,
        status: dict[str, Any],
        error: str,
        error_code: str,
        mutate_status: bool = False,
    ) -> dict[str, Any]:
        next_status = dict(status)
        if mutate_status:
            next_status = _as_dict(
                save_status(
                    self.paths,
                    _stale_download_failed_status(next_status, message=error),
                )
            )
        return _as_dict(_failure_result(status=next_status, error=error, error_code=error_code))

    def _install_failure_locked(
        self,
        *,
        status: dict[str, Any],
        error: str,
        error_code: str,
    ) -> dict[str, Any]:
        next_status = _as_dict(
            save_status(
                self.paths,
                {
                    **dict(status),
                    "lastError": str(error or "").strip(),
                },
                phase=INSTALL_WRITE_PHASE,
            )
        )
        return _as_dict(_failure_result(status=next_status, error=error, error_code=error_code))

    def _install_handoff_unconfirmed_locked(
        self,
        *,
        status: dict[str, Any],
        zip_path: Path,
        temp_helper: Path | None,
    ) -> dict[str, Any]:
        error = "Baluffo did not confirm the install handoff. Try install again."
        with contextlib.suppress(OSError):
            write_handoff_diagnostics(self.paths)
        clear_handoff_request(self.paths)
        clear_install_plan(self.paths)
        clear_staged_helper(temp_helper)
        retryable_status = _as_dict(
            save_status(
                self.paths,
                _retryable_install_status(status, zip_path=zip_path, error=error),
                phase=INSTALL_WRITE_PHASE,
            )
        )
        return _as_dict(
            _failure_result(
                status=retryable_status,
                error=error,
                error_code="install_handoff_unconfirmed",
            )
        )

    def load_public_keys(self) -> dict[str, bytes]:
        return _as_bytes_dict(
            load_desktop_update_public_keys(
                candidate_paths=desktop_update_public_key_candidate_paths(self.paths.ship_root),
            )
        )

    def get_status_payload(
        self, *, verify_budget_ms: int | None = ARTIFACT_VERIFY_BUDGET_MS
    ) -> dict[str, Any]:
        """Status for the page poll: never waits more than the digest budget."""
        with self._lock:
            return dict(self._reconcile_status_locked(verify_budget_ms=verify_budget_ms))

    def warm_downloaded_artifact(self) -> dict[str, Any]:
        """Start the downloaded artifact's digest off the request path.

        The page polls update status within a second of launch and a portable
        artifact is hundreds of megabytes, so the digest is warmed here instead
        of on the first poll; `get_status_payload` still bounds its wait in case
        the read has not finished.
        """
        with self._lock:
            _cached, manifest, _release_notes, _release_notes_history = (
                self._load_cached_manifest_parts()
            )
            if not manifest:
                return {"requested": False, "reason": "no_cached_manifest"}
            artifact = _as_dict(manifest.get("portable_artifact"))
            if not str(artifact.get("sha256") or "").strip():
                return {"requested": False, "reason": "no_expected_digest"}
            artifact_path = self.paths.downloads_dir / _portable_artifact_name(manifest)
            if not artifact_path.is_file():
                return {"requested": False, "reason": "artifact_missing"}
            requested = warm_artifact_sha256(artifact_path)
        return {"requested": bool(requested), "path": str(artifact_path)}

    def _resolve_latest_release(self) -> dict[str, Any]:
        repo = resolve_release_repo(
            install_root=self.paths.install_root,
            ship_root=self.paths.ship_root,
        )
        if not repo:
            raise RuntimeError("Desktop update repository is not configured.")
        url = f"{resolve_github_api_base()}/repos/{repo}/releases?per_page=10"
        payload = fetch_json(url)
        if not isinstance(payload, list):
            raise RuntimeError("GitHub releases payload was not a list.")
        self._stable_releases = []
        for release in payload:
            if not isinstance(release, dict):
                continue
            if bool(release.get("draft")) or bool(release.get("prerelease")):
                continue
            self._stable_releases.append(dict(release))
        if self._stable_releases:
            return dict(self._stable_releases[0])
        raise RuntimeError("No stable GitHub release is available.")

    def _resolve_manifest_from_release(self, release: dict[str, Any]) -> dict[str, Any]:
        assets = _as_list(release.get("assets"))
        asset_name = desktop_artifact().manifest_asset
        manifest_asset = next(
            (
                asset
                for asset in assets
                if isinstance(asset, dict) and str(asset.get("name") or "").strip() == asset_name
            ),
            None,
        )
        if manifest_asset is None:
            raise RuntimeError(
                f"Stable GitHub release did not publish the desktop manifest asset {asset_name}."
            )
        manifest_url = str(manifest_asset.get("browser_download_url") or "").strip()
        if not manifest_url:
            raise RuntimeError("Desktop manifest asset is missing its download URL.")
        manifest = fetch_json(manifest_url)
        if not isinstance(manifest, dict):
            raise RuntimeError("Desktop manifest payload is invalid.")
        validate_desktop_manifest(manifest)
        verify_manifest_signature(manifest, public_keys=self.load_public_keys())
        if not str(manifest.get("release_notes_url") or "").strip():
            manifest["release_notes_url"] = str(release.get("html_url") or "").strip()
        return dict(manifest)

    def check_for_update(self, *, force: bool = False) -> dict[str, Any]:
        if not desktop_update_install_supported():
            # No release lookup on a platform this build cannot install anyway.
            with self._lock:
                return dict(save_status(self.paths, self._reconcile_status_locked()))
        with self._lock:
            current_version = self.current_version()
            status = self._reconcile_status_locked()
            terminal_stage = terminal_install_stage(
                status.get("installState"),
                status.get("installStage"),
            )
            terminal_error = str(status.get("lastError") or "").strip()
            last_checked_at = str(status.get("lastCheckedAt") or "").strip()
            if not force and last_checked_at and self.paths.manifest_cache_path.exists():
                last_checked = parse_iso(last_checked_at)
                if last_checked is not None:
                    age = (datetime.now(UTC) - last_checked).total_seconds()
                    if age < DEFAULT_RELEASE_CHECK_THROTTLE_SECONDS:
                        (
                            cached,
                            manifest,
                            release_notes,
                            release_notes_history,
                        ) = self._load_cached_manifest_parts()
                        if manifest:
                            return _as_dict(
                                save_status(
                                    self.paths,
                                    self._reconcile_status_locked(
                                        status=self._acknowledge_repair_result(
                                            _manifest_to_status(
                                                current_version=current_version,
                                                manifest=manifest,
                                                existing=status,
                                                release_notes=release_notes,
                                                release_notes_history=release_notes_history,
                                            )
                                        ),
                                        cached_manifest=cached,
                                        manifest=manifest,
                                    ),
                                )
                            )
            checking_status = {**status, "availability": "checking"}
            if not terminal_stage:
                checking_status["lastError"] = ""
            save_status(self.paths, checking_status)
        try:
            release = self._resolve_latest_release()
            manifest = self._resolve_manifest_from_release(release)
            release_notes = _normalize_release_notes_payload(
                release,
                fallback_url=str(manifest.get("release_notes_url") or "").strip(),
                fallback_title=str(manifest.get("version") or "").strip(),
            )
            stable_releases = list(self._stable_releases)
            if not stable_releases or _release_identity(stable_releases[0]) != _release_identity(
                release
            ):
                stable_releases = [release]
            release_notes_history = _normalize_release_notes_history(stable_releases)
            latest_release_notes_entry = _normalize_release_notes_entry(
                {
                    **release,
                    **release_notes,
                    "releaseTag": str(release.get("tag_name") or ""),
                    "releaseVersion": str(manifest.get("version") or ""),
                },
                fallback_url=str(manifest.get("release_notes_url") or "").strip(),
                fallback_title=str(manifest.get("version") or "").strip(),
                fallback_version=str(manifest.get("version") or "").strip(),
            )
            release_notes_history = _merge_release_notes_history(
                latest_release_notes_entry,
                release_notes_history,
            )
            write_json_atomic(
                self.paths.manifest_cache_path,
                {
                    "cachedAt": iso_now(),
                    "releaseId": int(release.get("id") or 0),
                    "releaseTag": str(release.get("tag_name") or ""),
                    "manifest": manifest,
                    "releaseNotes": release_notes,
                    "releaseNotesHistory": release_notes_history,
                },
            )
            next_status = _manifest_to_status(
                current_version=current_version,
                manifest=manifest,
                existing=load_status(self.paths, current_version=current_version),
                release_notes=release_notes,
                release_notes_history=release_notes_history,
            )
            next_status = self._acknowledge_repair_result(next_status)
            with self._lock:
                return dict(
                    self._reconcile_status_locked(
                        status=next_status,
                        cached_manifest=read_cached_manifest(self.paths),
                        manifest=manifest,
                    )
                )
        except (OSError, RuntimeError, ValueError) as exc:
            return _as_dict(
                save_status(
                    self.paths,
                    {
                        **load_status(self.paths, current_version=current_version),
                        "lastCheckedAt": iso_now(),
                        "availability": "error",
                        "updateAvailable": False,
                        "lastError": terminal_error if terminal_stage else str(exc),
                    },
                )
            )

    def _prune_obsolete_downloads(self, keep_path: Path | None = None) -> list[str]:
        if not self.paths.downloads_dir.exists():
            return []
        removed: list[str] = []
        keep_resolved = keep_path.resolve() if keep_path is not None else None
        for pattern in ("*.zip", "*.AppImage", "*.appimage"):
            for file in self.paths.downloads_dir.glob(pattern):
                if keep_resolved is not None and file.resolve() == keep_resolved:
                    continue
                with contextlib.suppress(OSError):
                    file.unlink()
                    removed.append(file.name)
        return removed

    def _run_download_worker(self, manifest: dict[str, Any]) -> None:
        artifact = _as_dict(manifest.get("portable_artifact"))
        target = self.paths.downloads_dir / _portable_artifact_name(manifest)
        last_reported_percent = -1

        def on_progress(downloaded: int, total: int) -> None:
            nonlocal last_reported_percent
            total_bytes = total or int(artifact.get("size_bytes") or 0)
            percent = int((downloaded / total_bytes) * 100) if total_bytes > 0 else 0
            clamped_percent = max(0, min(100, percent))
            if clamped_percent == last_reported_percent:
                return
            last_reported_percent = clamped_percent
            try:
                save_status(
                    self.paths,
                    {
                        **load_status(self.paths, current_version=self.current_version()),
                        "downloadState": "downloading",
                        "downloadedBytes": int(downloaded),
                        "totalBytes": int(total_bytes),
                        "downloadPercent": clamped_percent,
                        "lastError": "",
                    },
                )
            except (OSError, RuntimeError, ValueError):
                return

        try:
            download_file(str(artifact.get("url") or ""), target, on_progress=on_progress)
            expected_hash = str(artifact.get("sha256") or "").strip().lower()
            if expected_hash and compute_sha256(target).lower() != expected_hash:
                raise RuntimeError("Downloaded portable ZIP checksum mismatch.")
            self._prune_obsolete_downloads(keep_path=target)
            save_status(
                self.paths,
                {
                    **load_status(self.paths, current_version=self.current_version()),
                    "downloadState": "downloaded",
                    "downloadedBytes": int(target.stat().st_size),
                    "totalBytes": int(target.stat().st_size),
                    "downloadPercent": 100,
                    "installState": "ready",
                    "downloadedZipPath": str(target),
                    "lastError": "",
                },
            )
        except (OSError, RuntimeError, ValueError) as exc:
            with contextlib.suppress(OSError):
                target.unlink()
            current_status = load_status(self.paths, current_version=self.current_version())
            save_status(
                self.paths,
                {
                    **current_status,
                    "downloadState": "failed",
                    "installState": "idle",
                    "installStage": "idle",
                    "downloadedBytes": 0,
                    "downloadPercent": 0,
                    "downloadedZipPath": "",
                    "lastError": str(exc),
                },
            )
        finally:
            with self._lock:
                self._download_thread = None

    def download_update(self) -> dict[str, Any]:
        status = self.check_for_update(force=False)
        with self._lock:
            status = self._reconcile_status_locked(status=status)
            availability = str(status.get("availability") or "").strip().lower()
            download_state = str(status.get("downloadState") or "").strip().lower()
            install_state = str(status.get("installState") or "").strip().lower()
            if download_state == "downloading" and self._download_worker_alive_locked():
                return self._download_failure_locked(
                    status=status,
                    error="Update download already in progress.",
                    error_code="download_in_progress",
                )
            if download_state == "downloaded" or install_state == "ready":
                return self._download_failure_locked(
                    status=status,
                    error="The update ZIP is already downloaded and ready to install.",
                    error_code="update_ready_to_install",
                )
            if availability == "blocked":
                return self._download_failure_locked(
                    status=status,
                    error="This update is available but cannot be downloaded automatically from the current build.",
                    error_code=str(status.get("blockedReason") or "update_blocked"),
                )
            if availability != "available":
                return self._download_failure_locked(
                    status=status,
                    error=str(status.get("lastError") or "No update is available."),
                    error_code="no_update_available",
                )
            _cached, manifest, _release_notes, _release_notes_history = (
                self._load_cached_manifest_parts()
            )
            if not manifest:
                return self._download_failure_locked(
                    status=status,
                    error="No verified manifest is cached. Check for updates again.",
                    error_code="manifest_cache_missing",
                )
            try:
                self.paths.downloads_dir.mkdir(parents=True, exist_ok=True)
                state = _as_dict(
                    save_status(
                        self.paths,
                        {
                            **status,
                            "downloadState": "downloading",
                            "downloadedBytes": 0,
                            "totalBytes": int(
                                (_as_dict(manifest.get("portable_artifact"))).get("size_bytes") or 0
                            ),
                            "downloadPercent": 0,
                            "lastError": "",
                        },
                    )
                )
                thread = threading.Thread(
                    target=self._run_download_worker,
                    args=(manifest,),
                    daemon=True,
                    name="baluffo-desktop-update-download",
                )
                self._download_thread = thread
                thread.start()
                return {"started": True, "status": state}
            except (OSError, RuntimeError, ValueError) as exc:
                self._download_thread = None
                return self._download_failure_locked(
                    status=status,
                    error=f"Could not start the desktop update download: {exc}",
                    error_code="download_start_failed",
                    mutate_status=True,
                )

    def _ensure_install_preflight(self, zip_path: Path) -> None:
        artifact = desktop_artifact()
        if not zip_path.is_file():
            raise RuntimeError(f"Downloaded update artifact not found: {zip_path}")
        if not artifact.is_appimage:
            helper_path = self.paths.install_root / artifact.helper_name
            if not helper_path.is_file():
                raise RuntimeError(f"Installed desktop updater helper not found: {helper_path}")
        self.paths.updater_dir.mkdir(parents=True, exist_ok=True)
        self.paths.rollback_root.mkdir(parents=True, exist_ok=True)
        required_free = max(int(zip_path.stat().st_size) * 3, 128 * 1024 * 1024)
        data_root_usage = shutil.disk_usage(self.paths.updater_dir)
        if int(data_root_usage.free) < required_free:
            raise RuntimeError(
                "Not enough free disk space in the desktop update data root for staging and rollback."
            )
        if artifact.is_appimage:
            self._ensure_appimage_preflight(artifact, required_free=required_free)
            return
        install_root_usage = shutil.disk_usage(self.paths.install_root)
        if int(install_root_usage.free) < required_free:
            raise RuntimeError(
                "Not enough free disk space in the Baluffo install root for runtime replacement."
            )

    @staticmethod
    def _ensure_appimage_preflight(artifact: DesktopArtifact, *, required_free: int) -> None:
        """An AppImage update writes beside the AppImage, so that folder must accept it."""
        target = artifact.replace_target
        if target is None or not target.is_file():
            raise RuntimeError("Baluffo could not find the AppImage it is running from.")
        folder = target.parent
        probe = folder / f".baluffo-update-probe-{uuid.uuid4().hex}"
        try:
            probe.write_text("ok", encoding="utf-8")
            probe.unlink()
        except OSError as exc:
            raise RuntimeError(
                "The AppImage's folder is not writable, so Baluffo cannot replace it: "
                f"{folder}. Move the AppImage somewhere you own and try again."
            ) from exc
        usage = shutil.disk_usage(folder)
        if int(usage.free) < required_free:
            raise RuntimeError(
                "Not enough free disk space next to the AppImage for the new build and its rollback copy."
            )

    @staticmethod
    def _appimage_rollback_path(artifact: DesktopArtifact, manifest: dict[str, Any]) -> Path:
        target = artifact.replace_target
        if target is None:
            raise RuntimeError("Baluffo could not find the AppImage it is running from.")
        version = str(manifest.get("version") or "").strip()
        stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
        return target.with_name(f".{target.name}.{version}-{stamp}.rollback")

    @staticmethod
    def _repair_snapshot_root(status: dict[str, Any]) -> Path | None:
        text = str(status.get("rollbackPath") or "").strip()
        return Path(text).expanduser().resolve() if text else None

    def _repair_snapshot_available(self, status: dict[str, Any]) -> bool:
        rollback_root = self._repair_snapshot_root(status)
        if rollback_root is None:
            return False
        snapshot_root = rollback_root / "runtime"
        return bool(
            (snapshot_root / "Baluffo.exe").is_file()
            and (snapshot_root / "ship" / "app" / "current.txt").is_file()
        )

    @staticmethod
    def _repair_zip_available(status: dict[str, Any], manifest: dict[str, Any]) -> bool:
        """A signed release ZIP can rebuild the install when the snapshot is gone."""
        artifact = _as_dict(manifest.get("portable_artifact"))
        if not str(artifact.get("url") or "").strip():
            return False
        if not str(artifact.get("sha256") or "").strip():
            return False
        target = str(status.get("targetVersion") or "").strip()
        return not target or str(manifest.get("version") or "").strip() == target

    def _repair_mode(self, status: dict[str, Any], manifest: dict[str, Any]) -> str:
        if not terminal_install_stage(status.get("installState"), status.get("installStage")):
            return ""
        artifact = desktop_artifact()
        if artifact.is_appimage:
            return ""
        if not (self.paths.install_root / artifact.helper_name).is_file():
            return ""
        if self._repair_snapshot_available(status):
            return "restore-snapshot"
        if self._repair_zip_available(status, manifest):
            return "reextract-zip"
        return ""

    def _repair_available(self, status: dict[str, Any], manifest: dict[str, Any]) -> bool:
        return bool(self._repair_mode(status, manifest))

    @staticmethod
    def _repair_snapshot_version(status: dict[str, Any]) -> str:
        rollback_root = DesktopUpdateService._repair_snapshot_root(status)
        if rollback_root is None:
            return ""
        pointer = rollback_root / "runtime" / "ship" / "app" / "current.txt"
        try:
            return pointer.read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    @staticmethod
    def _acknowledge_repair_result(status: dict[str, Any]) -> dict[str, Any]:
        """Clear a shown repair result when the user asks for a fresh check."""
        next_status = dict(status)
        if str(next_status.get("repairState") or "").strip().lower() != "repaired":
            return next_status
        next_status.update(
            {
                "repairState": "idle",
                "repairAction": "",
                "repairError": "",
                "repairAvailable": False,
            }
        )
        return next_status

    def request_repair(self) -> dict[str, Any]:
        """Start the existing helper repair mode after closing the desktop app.

        The launcher owns the stop: this writes a repair handoff, the browser
        watchdog sees it, the launcher closes the app and starts the helper. The
        helper waits for that launcher to exit before restoring the snapshot, so
        the restore never runs over a live install.
        """
        with self._lock:
            status = self._reconcile_status_locked()
            stage = terminal_install_stage(
                status.get("installState"),
                status.get("installStage"),
            )
            if not stage:
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=(
                            "No terminal desktop install failure is recorded; "
                            "there is nothing to repair."
                        ),
                        error_code="install_repair_not_needed",
                    )
                )
            artifact = desktop_artifact()
            if artifact.is_appimage:
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=(
                            "Automatic repair is only available for the portable "
                            "desktop build. Follow the recovery steps for the AppImage."
                        ),
                        error_code="install_repair_unavailable",
                    )
                )
            helper_source = self.paths.install_root / artifact.helper_name
            if not helper_source.is_file():
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=f"Installed desktop updater helper not found: {helper_source}",
                        error_code="install_repair_unavailable",
                    )
                )
            _cached, repair_manifest, _notes, _history = self._load_cached_manifest_parts()
            repair_mode = self._repair_mode(status, repair_manifest)
            if not repair_mode:
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=(
                            "Automatic repair is unavailable for this install. "
                            "Neither the retained portable rollback snapshot nor a "
                            "verified release ZIP is available."
                        ),
                        error_code="install_repair_unavailable",
                    )
                )
            session_root = resolve_desktop_session_root()
            session_state = read_desktop_session_state(session_root)
            launcher_pid = int(session_state.get("launcherPid") or 0)
            launcher_token = str(session_state.get("launcherToken") or "").strip()
            if launcher_pid <= 0 or not launcher_token:
                return _as_dict(
                    _failure_result(
                        status=status,
                        error="The desktop launcher session is unavailable for updater repair.",
                        error_code="install_session_unavailable",
                    )
                )
            helper_source = self.paths.install_root / artifact.helper_name
            helper_suffix = Path(artifact.helper_name).suffix
            temp_helper = (
                Path(tempfile.gettempdir()).resolve()
                / f"BaluffoUpdater-repair-{uuid.uuid4().hex}{helper_suffix}"
            )
            try:
                shutil.copy2(helper_source, temp_helper)
            except (OSError, shutil.Error) as exc:
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=f"Could not stage the updater repair helper: {exc}",
                        error_code="install_repair_start_failed",
                    )
                )
            requested_at = iso_now()
            repair_plan = {
                "planVersion": 1,
                "mode": repair_mode,
                "dataDir": str(self.paths.data_dir),
                "installRoot": str(self.paths.install_root),
                "helperPath": str(temp_helper),
                "launcherPid": launcher_pid,
                "launcherToken": launcher_token,
                "desktopSessionRoot": str(session_root),
                "expectedVersion": (
                    self._repair_snapshot_version(status)
                    if repair_mode == "restore-snapshot"
                    else str(status.get("targetVersion") or status.get("latestVersion") or "")
                ),
                "discardSnapshot": False,
                "relaunch": True,
                "panel": True,
                "requestedAt": requested_at,
            }
            saved = status
            try:
                clear_handoff_request(self.paths)
                clear_install_plan(self.paths)
                clear_handoff_diagnostics(self.paths)
                write_json_atomic(self.paths.repair_plan_path, repair_plan)
                saved = _as_dict(
                    save_status(
                        self.paths,
                        {
                            **status,
                            "repairState": "repairing",
                            "repairAction": repair_mode,
                            "repairRequestedAt": requested_at,
                            "repairError": "",
                            "repairAvailable": True,
                        },
                    )
                )
                write_json_atomic(
                    self.paths.repair_request_path,
                    {
                        "requestedAt": requested_at,
                        "mode": repair_mode,
                        "launcherPid": launcher_pid,
                        "launcherToken": launcher_token,
                    },
                )
            except (OSError, ValueError) as exc:
                with contextlib.suppress(OSError, ValueError):
                    self.paths.repair_plan_path.unlink()
                    self.paths.repair_request_path.unlink()
                    save_status(self.paths, status)
                with contextlib.suppress(OSError):
                    temp_helper.unlink()
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=f"Could not start the desktop install repair: {exc}",
                        error_code="install_repair_start_failed",
                    )
                )
            return {
                "started": True,
                "status": saved,
                "exitRequested": True,
            }

    def request_install(self) -> dict[str, Any]:
        with self._lock:
            status = self._reconcile_status_locked()
            if terminal_install_stage(
                status.get("installState"),
                status.get("installStage"),
            ):
                return _as_dict(
                    _failure_result(
                        status=status,
                        error=(
                            "The previous desktop update could not be rolled back. "
                            "Repair the install before trying again."
                        ),
                        error_code="install_terminal_rollback_failed",
                    )
                )
            if str(status.get("downloadState") or "").strip().lower() != "downloaded":
                return self._install_failure_locked(
                    status=status,
                    error="Update ZIP is not ready to install.",
                    error_code="install_not_ready",
                )
            _cached, manifest, _release_notes, _release_notes_history = (
                self._load_cached_manifest_parts()
            )
            artifact = desktop_artifact()
            if not manifest:
                return self._install_failure_locked(
                    status=status,
                    error="No verified manifest is cached. Check for updates again.",
                    error_code="manifest_cache_missing",
                )
            zip_path = Path(str(status.get("downloadedZipPath") or "")).expanduser().resolve()
            try:
                self._ensure_install_preflight(zip_path)
            except (OSError, RuntimeError, ValueError) as exc:
                return self._install_failure_locked(
                    status=status,
                    error=str(exc),
                    error_code="install_preflight_failed",
                )
            session_root = resolve_desktop_session_root()
            session_state = read_desktop_session_state(session_root)
            launcher_pid = int(session_state.get("launcherPid") or 0)
            launcher_token = str(session_state.get("launcherToken") or "").strip()
            if launcher_pid <= 0 or not launcher_token:
                return self._install_failure_locked(
                    status=status,
                    error="The desktop launcher session is unavailable for updater handoff.",
                    error_code="install_session_unavailable",
                )
            helper_source = self.paths.install_root / artifact.helper_name
            helper_suffix = ".exe" if not artifact.is_appimage else ""
            temp_helper = (
                Path(tempfile.gettempdir()).resolve()
                / f"BaluffoUpdater-{uuid.uuid4().hex}{helper_suffix}"
            )
            try:
                shutil.copy2(helper_source, temp_helper)
                if artifact.is_appimage:
                    temp_helper.chmod(0o755)
            except (OSError, shutil.Error) as exc:
                return self._install_failure_locked(
                    status=status,
                    error=f"Could not stage the updater helper: {exc}",
                    error_code="install_start_failed",
                )
            try:
                clear_success_marker(self.paths)
                clear_handoff_diagnostics(self.paths)
                rollback_path = (
                    self._appimage_rollback_path(artifact, manifest)
                    if artifact.is_appimage
                    else self.paths.rollback_root
                    / (
                        f"{str(manifest.get('version') or '').strip()}-"
                        f"{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}"
                    )
                )
                plan = {
                    "planVersion": 1,
                    "artifactKind": artifact.kind,
                    "targetArtifactPath": str(artifact.replace_target or ""),
                    "relaunchArgs": list(artifact.relaunch_args),
                    "installRoot": str(self.paths.install_root),
                    "dataDir": str(self.paths.data_dir),
                    "tempHelperPath": str(temp_helper),
                    "targetVersion": str(manifest.get("version") or "").strip(),
                    "currentVersion": self.current_version(),
                    "manifestPath": str(self.paths.manifest_cache_path),
                    "downloadedZipPath": str(zip_path),
                    "expectedZipSha256": str(
                        _as_dict(manifest.get("portable_artifact")).get("sha256") or ""
                    ).strip(),
                    "manifestKeyId": str(manifest.get("key_id") or "").strip(),
                    "rollbackPath": str(rollback_path),
                    "updaterWorkingDir": str(self.paths.updater_dir),
                    "helperStdoutPath": str(self.paths.helper_stdout_log_path),
                    "helperStderrPath": str(self.paths.helper_stderr_log_path),
                    "helperDiagnosticsPath": str(self.paths.helper_diagnostics_log_path),
                    "createdAt": iso_now(),
                    "launcherPid": launcher_pid,
                    "launcherToken": launcher_token,
                    "desktopSessionRoot": str(session_root),
                }
                write_json_atomic(self.paths.install_plan_path, plan)
                write_json_atomic(
                    self.paths.handoff_request_path,
                    {
                        "requestedAt": iso_now(),
                        "targetVersion": str(manifest.get("version") or "").strip(),
                        "launcherPid": launcher_pid,
                        "launcherToken": launcher_token,
                    },
                )
                save_status(
                    self.paths,
                    {
                        **status,
                        "installState": "handoff_requested",
                        "installStage": "preparing",
                        "installStageLabel": install_stage_label(
                            "handoff_requested",
                            "preparing",
                        ),
                        "helperUpdatedAt": iso_now(),
                        "lastError": "",
                        "manifestPath": str(self.paths.manifest_cache_path),
                        "downloadedZipPath": str(zip_path),
                        "rollbackPath": str(rollback_path),
                    },
                    phase=INSTALL_WRITE_PHASE,
                )
                verified_status = load_status(self.paths, current_version=self.current_version())
                verified_status, credible_handoff_plan, _stale_handoff = _reconcile_handoff_status(
                    self.paths,
                    verified_status,
                )
                if not credible_handoff_plan or not _handoff_status_pending(verified_status):
                    return self._install_handoff_unconfirmed_locked(
                        status=status,
                        zip_path=zip_path,
                        temp_helper=temp_helper,
                    )
                return {
                    "started": True,
                    "status": verified_status,
                    "exitRequested": True,
                }
            except (OSError, RuntimeError, ValueError) as exc:
                return self._install_failure_locked(
                    status=status,
                    error=f"Could not start the desktop update install: {exc}",
                    error_code="install_start_failed",
                )
