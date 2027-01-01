"""Side effects: process ownership, src-module isolation. Verify: npm run test:frontend:packaged:desktop-lifecycle-rehearsal."""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, cast

from src.shared.utils import int_or_default as _as_int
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


def _reclaim_process_result(
    target: str,
    data_dir: Path,
    reason: str,
    *,
    trace: Callable[..., None],
    status: str = "skipped",
    pid: int = 0,
    port: int = 0,
    confirmed: bool = False,
    **details: object,
) -> dict[str, Any]:
    result = _stale_runtime_reclaim_result(
        target,
        status=status,
        reason=reason,
        pid=pid,
        port=port,
        confirmed=confirmed,
        **details,
    )
    trace(data_dir, **result)
    return result


def _reclaim_inputs(target: str, stale_state: dict[str, object]) -> tuple[int, int, str, object]:
    port = _as_int(stale_state.get(f"{target}Port"))
    pid = _as_int(stale_state.get(f"{target}Pid"))
    owner_token = (
        str(stale_state.get("desktopOwnerToken") or "").strip() if target == "bridge" else ""
    )
    return port, pid, owner_token, stale_state.get("exePath")


def _reclaim_preflight_failure(
    target: str,
    *,
    port: int,
    pid: int,
    owner_token: str,
    session_exe_path: object,
    data_dir: Path,
    trace: Callable[..., None],
    normalize_path: Callable[[object], str],
    pids_on_port: Callable[[int], set[int]],
) -> tuple[dict[str, Any] | None, list[int]]:
    if port <= 0:
        return (
            _reclaim_process_result(
                target, data_dir, f"missing_{target}_port", trace=trace, pid=pid, port=port
            ),
            [],
        )
    if target == "bridge" and not owner_token:
        return (
            _reclaim_process_result(
                target,
                data_dir,
                "missing_desktop_owner_token",
                trace=trace,
                pid=pid,
                port=port,
            ),
            [],
        )
    if not normalize_path(session_exe_path):
        return (
            _reclaim_process_result(
                target, data_dir, "missing_exe_path", trace=trace, pid=pid, port=port
            ),
            [],
        )
    listener_pids = sorted(pids_on_port(port))
    if not listener_pids:
        return (
            _reclaim_process_result(
                target,
                data_dir,
                "no_listener_on_expected_port",
                trace=trace,
                status="not_found",
                pid=pid,
                port=port,
            ),
            [],
        )
    if len(listener_pids) != 1:
        return (
            _reclaim_process_result(
                target,
                data_dir,
                f"ambiguous_{target}_listener",
                trace=trace,
                pid=pid,
                port=port,
            ),
            [],
        )
    return None, listener_pids


def _reclaim_identity_failure(
    target: str,
    *,
    api: Any,
    port: int,
    pid: int,
    owner_token: str,
    session_exe_path: object,
    listener_pids: list[int],
    bridge_confirmed: bool,
    data_dir: Path,
    trace: Callable[..., None],
    image_matches: Callable[..., bool],
) -> dict[str, Any] | None:
    listener_pid = listener_pids[0]
    if pid > 0:
        if not api.is_process_alive(pid):
            return _reclaim_process_result(
                target,
                data_dir,
                f"stored_{target}_pid_not_alive",
                trace=trace,
                pid=listener_pid,
                port=port,
            )
        if listener_pid != pid:
            return _reclaim_process_result(
                target,
                data_dir,
                f"{target}_pid_mismatch",
                trace=trace,
                pid=listener_pid,
                port=port,
            )
    elif target == "site" and not bridge_confirmed:
        return _reclaim_process_result(
            target,
            data_dir,
            "bridge_not_confirmed",
            trace=trace,
            pid=listener_pid,
            port=port,
        )
    if target == "bridge":
        bridge_health = api.get_baluffo_bridge_health(port, timeout_s=0.75)
        if not api._bridge_health_matches_owner_session(bridge_health, owner_token=owner_token):
            return _reclaim_process_result(
                target,
                data_dir,
                "bridge_owner_identity_mismatch",
                trace=trace,
                pid=listener_pid,
                port=port,
            )
    if not image_matches(listener_pid, expected_exe_path=session_exe_path):
        return _reclaim_process_result(
            target,
            data_dir,
            f"{target}_image_path_mismatch",
            trace=trace,
            pid=listener_pid,
            port=port,
            listenerPidsBefore=listener_pids,
            imagePathMatched=False,
        )
    return None


def _reclaim_termination_result(
    target: str,
    *,
    api: Any,
    port: int,
    listener_pids: list[int],
    data_dir: Path,
    trace: Callable[..., None],
    pids_on_port: Callable[[int], set[int]],
    terminate_tree: Callable[[int], dict[str, object]],
) -> dict[str, Any]:
    listener_pid = listener_pids[0]
    target_alive_before = bool(api.is_process_alive(listener_pid))
    termination = terminate_tree(listener_pid)
    listener_pids_after = sorted(pids_on_port(port))
    termination_details = {
        **{key: value for key, value in termination.items() if key != "pid"},
        "listenerPidsBefore": listener_pids,
        "listenerPidsAfter": listener_pids_after,
        "imagePathMatched": True,
        "targetAliveBefore": target_alive_before,
    }
    if listener_pids_after:
        return _reclaim_process_result(
            target,
            data_dir,
            f"{target}_termination_failed",
            trace=trace,
            status="failed",
            pid=listener_pid,
            port=port,
            confirmed=True,
            **termination_details,
        )
    return _reclaim_process_result(
        target,
        data_dir,
        f"{target}_terminated",
        trace=trace,
        status="killed",
        pid=listener_pid,
        port=port,
        confirmed=True,
        **termination_details,
    )


def _try_reclaim_stale_process(
    target: str,
    stale_state: dict[str, object],
    *,
    data_dir: Path,
    api: Any,
    trace: Callable[..., None],
    normalize_path: Callable[[object], str],
    pids_on_port: Callable[[int], set[int]],
    image_matches: Callable[..., bool],
    terminate_tree: Callable[[int], dict[str, object]],
    bridge_confirmed: bool = False,
) -> dict[str, Any]:
    """Shared bridge/site stale-process reclaim flow used by both platforms."""
    port, pid, owner_token, session_exe_path = _reclaim_inputs(target, stale_state)
    failure, listener_pids = _reclaim_preflight_failure(
        target,
        port=port,
        pid=pid,
        owner_token=owner_token,
        session_exe_path=session_exe_path,
        data_dir=data_dir,
        trace=trace,
        normalize_path=normalize_path,
        pids_on_port=pids_on_port,
    )
    if failure is not None:
        return failure
    failure = _reclaim_identity_failure(
        target,
        api=api,
        port=port,
        pid=pid,
        owner_token=owner_token,
        session_exe_path=session_exe_path,
        listener_pids=listener_pids,
        bridge_confirmed=bridge_confirmed,
        data_dir=data_dir,
        trace=trace,
        image_matches=image_matches,
    )
    if failure is not None:
        return failure
    return _reclaim_termination_result(
        target,
        api=api,
        port=port,
        listener_pids=listener_pids,
        data_dir=data_dir,
        trace=trace,
        pids_on_port=pids_on_port,
        terminate_tree=terminate_tree,
    )


def _reclaim_stale_runtime_children(
    stale_state: dict[str, object],
    *,
    data_dir: Path,
    api: Any,
    skipped_result: Callable[..., dict[str, Any]],
    try_bridge: Callable[..., dict[str, Any]],
    try_site: Callable[..., dict[str, Any]],
    enabled: bool = True,
) -> dict[str, Any]:
    """Shared runtime-children reclaim orchestrator used by both platforms."""
    if not enabled or not stale_state:
        return {
            "blocked": False,
            "reason": "",
            "target": "",
            "bridge": skipped_result(
                "bridge",
                status="skipped",
                reason="runtime_reclaim_not_applicable",
            ),
            "site": skipped_result(
                "site",
                status="skipped",
                reason="runtime_reclaim_not_applicable",
            ),
        }
    api._append_startup_trace(
        data_dir,
        "desktop_stale_runtime_reclaim_started",
        bridgePort=_as_int(stale_state.get("bridgePort")),
        sitePort=_as_int(stale_state.get("sitePort")),
    )
    bridge_result = try_bridge(stale_state, data_dir=data_dir)
    if str(bridge_result.get("status") or "") == "failed":
        return {
            "blocked": True,
            "reason": "stale_bridge_cleanup_failed",
            "target": "bridge",
            "bridge": bridge_result,
            "site": skipped_result(
                "site",
                status="skipped",
                reason="bridge_cleanup_failed",
            ),
        }
    site_result = try_site(
        stale_state,
        bridge_confirmed=bool(bridge_result.get("confirmed")),
        data_dir=data_dir,
    )
    if str(site_result.get("status") or "") == "failed":
        return {
            "blocked": True,
            "reason": "stale_site_cleanup_failed",
            "target": "site",
            "bridge": bridge_result,
            "site": site_result,
        }
    return {
        "blocked": False,
        "reason": "",
        "target": "",
        "bridge": bridge_result,
        "site": site_result,
    }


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
