"""Side effects: process ownership, src-module isolation. Verify: npm run test:frontend:packaged:desktop-lifecycle-rehearsal."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

from src.ship import process_scope as _process_scope

from ._compat import desktop_api

_EXPECTED_TERMINATE_EXCEPTIONS = (OSError, subprocess.SubprocessError)

_pushd = _process_scope.pushd
_patched_syspath = _process_scope.patched_syspath
_isolate_src_package_modules = _process_scope.isolated_src_package


def _stale_runtime_reclaim_result(
    target: str,
    *,
    status: str,
    reason: str,
    pid: int = 0,
    port: int = 0,
    confirmed: bool = False,
    **details: object,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "target": str(target or ""),
        "status": str(status or ""),
        "reason": str(reason or ""),
        "pid": int(pid or 0),
        "port": int(port or 0),
        "confirmed": bool(confirmed),
    }
    result.update(details)
    return result


def _install_termination_handlers() -> None:
    """Turn SIGTERM/SIGINT into SystemExit so launch cleanup still runs.

    The default disposition ends the process inside the kernel, skipping the
    ``finally`` blocks that stop the site, bridge, and browser children and
    release the instance lock, which is how a ``kill`` used to leave the app's
    ports served by orphaned children.
    """
    if os.name == "nt":
        return

    def _raise_exit(signum: int, _frame: object) -> None:
        raise SystemExit(128 + int(signum))

    for signum in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(OSError, RuntimeError, ValueError):
            if signal.getsignal(signum) is signal.SIG_DFL:
                signal.signal(signum, _raise_exit)


def _entry_command() -> list[str]:
    api = desktop_api()
    if getattr(api.sys, "frozen", False):
        return [api.sys.executable]
    return [api.sys.executable, str(Path(str(api.__file__ or "")).resolve())]


def build_child_command(
    mode: str,
    *,
    root: Path,
    port: int,
    bridge_host: str = "127.0.0.1",
    bridge_port: int | None = None,
    data_dir: Path | None = None,
    desktop_runtime: bool = False,
    owner_mode: str = "",
    owner_token: str = "",
    desktop_session_id: str = "",
    started_by: str = "",
    owner_idle_timeout_s: float = 0.0,
) -> list[str]:
    normalized = str(mode or "").strip().lower()
    if normalized not in {"site", "bridge"}:
        raise ValueError("Invalid child mode")
    command = _entry_command()
    if normalized == "site":
        child_command = command + ["__child_site__", "--root", str(root), "--port", str(port)]
        if desktop_runtime:
            child_command.append("--desktop-runtime")
            child_command.extend(["--bridge-host", str(bridge_host)])
            if bridge_port is not None:
                child_command.extend(["--bridge-port", str(int(bridge_port))])
        return child_command
    child_command = command + [
        "__child_bridge__",
        "--root",
        str(root),
        "--bind-host",
        str(bridge_host),
        "--port",
        str(port),
        "--data-dir",
        str(data_dir or (root / "data")),
    ]
    if desktop_runtime:
        child_command.append("--desktop-runtime")
    if str(owner_mode or "").strip():
        child_command.extend(["--owner-mode", str(owner_mode)])
    if str(owner_token or "").strip():
        child_command.extend(["--owner-token", str(owner_token)])
    if str(desktop_session_id or "").strip():
        child_command.extend(["--desktop-session-id", str(desktop_session_id)])
    if str(started_by or "").strip():
        child_command.extend(["--started-by", str(started_by)])
    if float(owner_idle_timeout_s or 0.0) > 0.0:
        child_command.extend(["--owner-idle-timeout-s", str(float(owner_idle_timeout_s))])
    return child_command


def start_child_process(
    command: Sequence[str],
    *,
    extra_env: dict[str, str] | None = None,
    job_handle: int | None = None,
) -> subprocess.Popen[str]:
    api = desktop_api()
    env = None
    if extra_env:
        env = api.os.environ.copy()
        env.update({key: str(value) for key, value in extra_env.items()})
    if api.os.name == "nt":
        # CREATE_NO_WINDOW suppresses console; CREATE_NEW_PROCESS_GROUP enables targeted terminate.
        proc = api.subprocess.Popen(
            list(command),
            stdout=api.subprocess.DEVNULL,
            stderr=api.subprocess.DEVNULL,
            text=True,
            env=env,
            creationflags=int(getattr(api.subprocess, "CREATE_NO_WINDOW", 0))
            | int(getattr(api.subprocess, "CREATE_NEW_PROCESS_GROUP", 0)),
            close_fds=True,
        )
    else:
        # POSIX has no kill-on-close job: the kernel must end the child when the
        # launcher ends, or the site/bridge keep owning the app's ports.
        proc = api.subprocess.Popen(
            list(command),
            stdout=api.subprocess.DEVNULL,
            stderr=api.subprocess.DEVNULL,
            text=True,
            env=env,
            preexec_fn=api._linux_pdeathsig_preexec(os.getpid()),
        )
    if job_handle and proc.pid:
        # Attach child to kill-on-close job for guaranteed cleanup on launcher exit.
        try:
            api._windows_try_assign_pid_to_job(job_handle, int(proc.pid))
        except OSError:
            api.terminate_process(proc)
            raise
    return cast(subprocess.Popen[str], proc)


def terminate_process(process: subprocess.Popen[str] | None) -> None:
    api = desktop_api()
    if process is None or process.poll() is not None:
        return
    if api.os.name == "nt":
        with contextlib.suppress(*_EXPECTED_TERMINATE_EXCEPTIONS):
            api.subprocess.run(
                ["taskkill", "/PID", str(int(process.pid)), "/T", "/F"],
                stdout=api.subprocess.DEVNULL,
                stderr=api.subprocess.DEVNULL,
                check=False,
                timeout=10,
            )
            process.wait(timeout=5)
            return
    with contextlib.suppress(*_EXPECTED_TERMINATE_EXCEPTIONS):
        process.terminate()
        process.wait(timeout=5)
