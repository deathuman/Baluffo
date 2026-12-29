import contextlib
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

from src.app_version import APP_VERSION
from src.ship import desktop_app
from src.ship.desktop_app import _windows as windows_desktop_app
from tests.helpers.ports import ADMIN_BRIDGE_TEST_PORT

REPO_ROOT = Path(__file__).resolve().parents[2]


def child_env() -> dict[str, str]:
    """Probe environment with the repo importable (a script's own dir is on sys.path)."""
    env = dict(os.environ)
    existing = [part for part in env.get("PYTHONPATH", "").split(os.pathsep) if part]
    env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT), *existing])
    return env


def desktop_runtime_config(**overrides: Any) -> desktop_app.DesktopRuntimeConfig:
    ship_root = Path(overrides.pop("ship_root", "C:/tmp/baluffo-ship"))
    values = {
        "ship_root": ship_root,
        "site_port": 8080,
        "bridge_port": ADMIN_BRIDGE_TEST_PORT,
        "bridge_host": "127.0.0.1",
        "data_dir": ship_root / "data",
        "open_path": "jobs.html",
        "title": "Baluffo",
        "startup_probe": False,
    }
    values.update(overrides)
    return desktop_app.DesktopRuntimeConfig(**values)


def launcher_session(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "launcherPid": 1234,
        "launcherToken": "existing-launcher-token",
        "bridgePort": ADMIN_BRIDGE_TEST_PORT,
        "url": "http://127.0.0.1:8080/jobs.html?desktop=1",
        "browserPath": "C:/Edge/msedge.exe",
    }
    values.update(overrides)
    return values


def stale_launcher_session(**overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "launcherPid": 321,
        "launcherToken": "stale-launcher-token",
        "desktopSessionId": "stale-session",
        "desktopOwnerToken": "stale-owner",
        "launcherStartedAt": "2026-04-20T05:00:00+00:00",
        "sitePort": 8080,
        "bridgePort": ADMIN_BRIDGE_TEST_PORT,
        "bridgeHost": "127.0.0.1",
        "exePath": "C:/tmp/Baluffo.exe",
        "dataDir": "C:/tmp/baluffo-ship/data",
    }
    values.update(overrides)
    return values


_WINDOWS_COMPAT_ATTRS = tuple(
    name
    for name in dir(windows_desktop_app)
    if name.startswith("_") and not (name.startswith("__") and name.endswith("__"))
)


@contextlib.contextmanager
def _patch_windows_compat_facade():
    fake_windows_os = SimpleNamespace(name="nt")
    with contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.object(desktop_app, "os", fake_windows_os))
        for name in _WINDOWS_COMPAT_ATTRS:
            stack.enter_context(
                mock.patch.object(
                    desktop_app,
                    name,
                    getattr(windows_desktop_app, name),
                    create=True,
                )
            )
        yield


@contextlib.contextmanager
def _patch_windows_desktop_app(
    kernel32: object,
    *,
    format_error: str = "Access is denied.",
):
    class _FakeJobInfo:
        def __init__(self) -> None:
            self.BasicLimitInformation = SimpleNamespace(LimitFlags=0)

    fake_ctypes = SimpleNamespace(
        windll=SimpleNamespace(kernel32=kernel32),
        FormatError=mock.Mock(return_value=format_error),
        byref=lambda obj: SimpleNamespace(_obj=obj),
        sizeof=lambda _obj: 1,
        wintypes=SimpleNamespace(DWORD=lambda value=0: SimpleNamespace(value=int(value))),
    )

    with contextlib.ExitStack() as stack:
        stack.enter_context(_patch_windows_compat_facade())
        stack.enter_context(mock.patch.object(desktop_app, "ctypes", fake_ctypes, create=True))
        stack.enter_context(
            mock.patch.object(desktop_app, "_PROCESS_ASSIGN_TO_JOB_ACCESS", 0x0101, create=True)
        )
        stack.enter_context(
            mock.patch.object(desktop_app, "_HANDLE_FLAG_INHERIT", 0x00000001, create=True)
        )
        stack.enter_context(
            mock.patch.object(
                desktop_app,
                "_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE",
                0x2000,
                create=True,
            )
        )
        stack.enter_context(
            mock.patch.object(
                desktop_app,
                "_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION_CLASS",
                9,
                create=True,
            )
        )
        stack.enter_context(
            mock.patch.object(
                desktop_app,
                "_JOBOBJECT_EXTENDED_LIMIT_INFORMATION",
                _FakeJobInfo,
                create=True,
            )
        )
        stack.enter_context(
            mock.patch.object(
                desktop_app,
                "_PROCESS_SYNCHRONIZE",
                0x00100000,
                create=True,
            )
        )
        stack.enter_context(
            mock.patch.object(
                desktop_app,
                "_PROCESS_QUERY_LIMITED_INFORMATION",
                0x1000,
                create=True,
            )
        )
        stack.enter_context(
            mock.patch.object(desktop_app, "_WAIT_TIMEOUT", 0x00000102, create=True)
        )
        stack.enter_context(mock.patch.object(desktop_app, "_STILL_ACTIVE", 259, create=True))
        yield fake_ctypes


def isolate_desktop_startup_side_effects(request, monkeypatch) -> None:
    """Stub desktop startup side effects shared by launcher orchestration tests."""
    monkeypatch.setattr(
        desktop_app, "_windows_create_kill_on_close_job", mock.Mock(return_value=None)
    )
    monkeypatch.setattr(desktop_app, "_windows_close_desktop_job", mock.Mock())
    monkeypatch.setattr(desktop_app, "get_baluffo_bridge_health", mock.Mock(return_value={}))
    monkeypatch.setattr(
        desktop_app, "_load_active_critical_desktop_tasks", mock.Mock(return_value=[])
    )
    monkeypatch.setattr(desktop_app, "load_session_state", mock.Mock(return_value={}))
    monkeypatch.setattr(
        desktop_app,
        "_reclaim_stale_instance_artifacts",
        mock.Mock(side_effect=AssertionError("unexpected stale runtime reclaim")),
    )
    if request.node.name.startswith("test_publish_success_marker_when_ready_async"):
        return
    monkeypatch.setattr(
        desktop_app,
        "wait_for_desktop_startup_ready",
        mock.Mock(return_value={"appVersion": APP_VERSION, "startupReady": True}),
    )
    monkeypatch.setattr(desktop_app, "publish_success_marker_when_ready_async", mock.Mock())
