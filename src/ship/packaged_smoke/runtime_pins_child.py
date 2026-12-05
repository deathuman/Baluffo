"""Child-script subprocess runner for the packaged runtime-pins lane.

The lane drives the packaged executable's own child-script mode, so a shipped
script executes with the versions and the browser the bundle ships rather than
the checkout's. The request it runs is built in ``runtime_pins_request``.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any


def run_child_script(
    exe_path: Path,
    runtime_root: Path,
    script_name: str,
    *,
    stdin_payload: str,
    script_args: tuple[str, ...] = (),
    hide_modules: tuple[str, ...] = (),
    timeout_s: float,
) -> dict[str, Any]:
    command = [
        str(exe_path),
        "__child_script__",
        "--root",
        str(runtime_root),
        "--script",
        script_name,
        *(f"--hide-modules={name}" for name in hide_modules),
        "--",
        *script_args,
    ]
    try:
        completed = subprocess.run(
            command,
            cwd=runtime_root,
            input=stdin_payload,
            timeout=max(5.0, float(timeout_s)),
            check=False,
            capture_output=True,
            text=True,
        )
    except subprocess.TimeoutExpired as exc:
        return {
            "exitCode": None,
            "stdout": str(exc.stdout or ""),
            "stderr": str(exc.stderr or ""),
            "timedOut": True,
        }
    except (OSError, subprocess.SubprocessError) as exc:
        return {"exitCode": None, "stdout": "", "stderr": str(exc), "timedOut": False}
    return {
        "exitCode": int(completed.returncode),
        "stdout": str(completed.stdout or ""),
        "stderr": str(completed.stderr or ""),
        "timedOut": False,
    }


def parse_child_json(stdout: str) -> dict[str, Any] | None:
    for line in reversed([line.strip() for line in stdout.splitlines() if line.strip()]):
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            return payload
    return None
