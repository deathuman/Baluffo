"""Child-script runner for the packaged runtime-pins lane.

The lane drives the packaged executable's own child-script mode, so the Scrapy
runner and the Playwright probe execute with the versions and the browser the
bundle ships rather than the checkout's. This leaf also resolves the runtime
tree those scripts run from, preferring the portable's own bootstrap runner and
falling back to its newest shipped version.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

SHIPPED_RUNNER_SCRIPT = "scrapers/runner.py"
RUNTIME_BOOTSTRAP_PARTS = ("ship", "app", "runtime-bootstrap")
PROBE_SCRIPT_NAME = "ship/runtime_pins_probe.py"


def crawl_payload(page_url: str, *, use_browser: bool) -> str:
    return json.dumps(
        {
            "source": {
                "name": "Runtime Pins Proof",
                "studio": "Runtime Pins Studio",
                "pages": [page_url],
                "nlPriority": False,
            },
            "runtime": {
                "timeout_s": 25,
                "retries": 0,
                "backoff_s": 0,
                "download_delay": 0,
                "use_browser": use_browser,
            },
        }
    )


def run_child_script(
    exe_path: Path,
    runtime_root: Path,
    script_name: str,
    *,
    stdin_payload: str,
    script_args: tuple[str, ...] = (),
    timeout_s: float,
) -> dict[str, Any]:
    command = [
        str(exe_path),
        "__child_script__",
        "--root",
        str(runtime_root),
        "--script",
        script_name,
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


def resolve_runtime_bootstrap_root(exe_path: Path) -> Path | None:
    """Find the shipped runtime root the app's own child-script mode accepts."""
    exe_dir = Path(exe_path).expanduser().resolve().parent
    bootstrap_root = exe_dir.joinpath(*RUNTIME_BOOTSTRAP_PARTS)
    if (bootstrap_root / "src" / "scrapers" / "runner.py").is_file():
        return bootstrap_root
    versions_root = bootstrap_root.parent / "versions"
    if not versions_root.is_dir():
        return None
    candidates = sorted(
        path for path in versions_root.glob("*/src/scrapers/runner.py") if path.is_file()
    )
    if not candidates:
        return None
    return candidates[-1].parents[2]
