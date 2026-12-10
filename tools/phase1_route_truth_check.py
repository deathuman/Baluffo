#!/usr/bin/env python3
"""Prove the build can add the 13 planned boards with the right routes.

The 13-row apply adds provider boards through ``POST /sources/manual``. That
route does not use ``extract_ats_route``, the static-runner mapper fixed in
0.3.079. It calls ``src.bridge.admin_registry_api.build_manual_candidate``.
0.3.079 leaves two measured defects on that path:

* ``https://jobs.eu.lever.co/quanticdream`` still builds ``api.lever.co``, which
  answers 404 for this board.
* ``https://careers.codewizards.io/jobs`` and
  ``https://careers.fingersoft.com/jobs`` infer no provider, so the row is added
  as ``static`` instead of Teamtailor.

This check starts the image on a throwaway data directory, waits for
``/app/ready``, and posts the rows to ``/sources/manual``. The three risky
probes are derived from the 13-row plan, so the expected route and id are the
row's own. Two controls (US Lever and canonical Teamtailor) prove the mapper is
not simply rejecting everything. Each response is checked with the same
``route_problems`` and source-id gates the slice uses. It never mounts the live
data directory, never calls ``/registry/approve``, and never retires a row. It is
a gate, not the apply.

The manual-add fix must ship in 0.3.080 or later. Run:

    python tools/phase1_route_truth_check.py \
        --image ghcr.io/deathuman/baluffo:0.3.080 \
        --rows _out/fetch_a7225e7489-repoint-proposed.json

Exit 0 only when the version, every probe, and the 13-row input pass.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

DEFAULT_IMAGE = "ghcr.io/deathuman/baluffo:0.3.080"
MIN_VERSION = "0.3.080"
DEFAULT_ROWS = Path("_out/fetch_a7225e7489-repoint-proposed.json")
CONTAINER_PORT = 8080

_VERSION_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)")


@dataclass(frozen=True)
class Probe:
    name: str
    url: str
    expected_id: str
    expected: Mapping[str, str]


# Controls: the same mapper must still accept the routes that already worked.
CONTROL_PROBES: tuple[Probe, ...] = (
    Probe(
        "usLever",
        "https://jobs.lever.co/playco",
        "lever:account:playco",
        {
            "adapter": "lever",
            "tenant": "playco",
            "api_url": "https://api.lever.co/v0/postings/playco?mode=json",
        },
    ),
    Probe(
        "teamtailorCanonical",
        "https://codewizards.teamtailor.com/jobs",
        "teamtailor:listing_url:https://codewizards.teamtailor.com/jobs",
        {
            "adapter": "teamtailor",
            "tenant": "codewizards",
            "listing_url": "https://codewizards.teamtailor.com/jobs",
        },
    ),
)

EXPECTED_ROUTE_TRUTH_IDS = frozenset(
    {
        "lever:account:quanticdream",
        "teamtailor:listing_url:https://careers.codewizards.io/jobs",
        "teamtailor:listing_url:https://careers.fingersoft.com/jobs",
    }
)


def version_tuple(value: str) -> tuple[int, int, int]:
    match = _VERSION_RE.match(str(value or "").strip())
    if not match:
        return (0, 0, 0)
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def version_at_least(actual: str, minimum: str) -> bool:
    return version_tuple(actual) >= version_tuple(minimum)


def _row_probe(row: Mapping[str, Any]) -> Probe:
    source_id = str(row.get("id") or "")
    expected = {
        key: str(row.get(key) or "")
        for key in ("adapter", "tenant", "api_url", "listing_url", "board_url")
        if str(row.get(key) or "")
    }
    return Probe(
        name=source_id,
        url=str(row.get("board_url") or row.get("listing_url") or row.get("api_url") or ""),
        expected_id=source_id,
        expected=expected,
    )


def load_plan(path: Path) -> tuple[list[Probe], dict[str, Any]]:
    """Read the 13-row plan and return one probe per route-truth row."""
    from tools.container_registry_routes import build_slice_from_rows, needs_route_truth

    problems: list[str] = []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return [], {"ok": False, "problems": [f"cannot read {path}: {exc}"], "flagged": []}
    register = list((data.get("buckets") or {}).get("register") or [])
    if len(register) != 13:
        problems.append(f"{path} has {len(register)} register rows, expected 13")
    try:
        additions = build_slice_from_rows(register).get("additions") or []
    except SystemExit as exc:
        problems.append(str(exc))
        additions = []
    if len(additions) != 13:
        problems.append(f"build_slice_from_rows made {len(additions)} additions, expected 13")

    probes: list[Probe] = []
    for row in register:
        if not isinstance(row, Mapping):
            problems.append("a register row is not an object")
            continue
        route = {
            key: str(row.get(key) or "")
            for key in ("adapter", "tenant", "api_url", "listing_url", "board_url")
            if str(row.get(key) or "")
        }
        if needs_route_truth(route):
            probes.append(_row_probe(row))
    flagged = [probe.expected_id for probe in probes]
    if set(flagged) != EXPECTED_ROUTE_TRUTH_IDS:
        problems.append(
            f"route-truth ids are {sorted(flagged)}, expected {sorted(EXPECTED_ROUTE_TRUTH_IDS)}"
        )
    return probes, {
        "ok": not problems,
        "rows": len(register),
        "additions": len(additions),
        "flagged": sorted(flagged),
        "problems": problems,
    }


def check_rows(path: Path) -> dict[str, Any]:
    _probes, summary = load_plan(path)
    return summary


def _http_json(url: str, *, payload: Mapping[str, Any] | None = None, timeout: int = 180) -> Any:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if data else {},
        method="POST" if data else "GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            body = response.read()
    except urllib.error.HTTPError as exc:
        raise RuntimeError(f"{url}: HTTP {exc.code} {exc.read()[:300]!r}") from exc
    except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as exc:
        raise RuntimeError(f"{url}: {exc}") from exc
    try:
        return json.loads(body.decode("utf-8"))
    except ValueError as exc:
        raise RuntimeError(f"{url}: response is not JSON: {body[:200]!r}") from exc


def run_probes(base_url: str, probes: Sequence[Probe]) -> list[dict[str, Any]]:
    from tools.container_registry_routes import route_problems

    results: list[dict[str, Any]] = []
    for probe in probes:
        source: Mapping[str, Any] = {}
        status = ""
        source_id = ""
        problems: list[str] = []
        try:
            response = _http_json(
                f"{base_url}/sources/manual", payload={"url": probe.url}, timeout=180
            )
            if not isinstance(response, Mapping):
                problems.append(f"unexpected manual response: {response!r}")
            else:
                status = str(response.get("status") or "")
                source_id = str(response.get("sourceId") or "")
                if status not in {"added", "duplicate"}:
                    problems.append(
                        f"manual status {status or '(missing)'} is not added or duplicate"
                    )
                if source_id != probe.expected_id:
                    problems.append(f"sourceId {source_id or '(missing)'} != {probe.expected_id}")
                raw_source = response.get("source")
                if isinstance(raw_source, Mapping):
                    source = raw_source
                problems.extend(route_problems(probe.expected, source))
        except RuntimeError as exc:
            problems.append(str(exc))
        results.append(
            {
                "name": probe.name,
                "expectedId": probe.expected_id,
                "url": probe.url,
                "status": status,
                "sourceId": source_id,
                "adapter": source.get("adapter"),
                "tenant": source.get("tenant") or source.get("account"),
                "apiUrl": source.get("api_url"),
                "listingUrl": source.get("listing_url"),
                "problems": problems,
                "ok": not problems,
            }
        )
    return results


def _docker(
    args: list[str], *, timeout: int = 120, check: bool = True
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and result.returncode != 0:
        raise RuntimeError(
            f"docker {' '.join(args)} failed: {result.stderr.strip() or result.stdout.strip()}"
        )
    return result


def _start_container(image: str, data_dir: Path) -> tuple[str, str]:
    name = f"baluffo-route-truth-{os.getpid()}-{int(time.time())}"
    try:
        _docker(
            [
                "run",
                "-d",
                "--rm",
                "--name",
                name,
                "-e",
                "BALUFFO_SYNC_DISABLE=1",
                "-p",
                f"127.0.0.1::{CONTAINER_PORT}",
                "-v",
                f"{data_dir}:/data",
                image,
            ],
            timeout=180,
        )
        port_output = _docker(["port", name, f"{CONTAINER_PORT}/tcp"]).stdout
    except Exception:
        _docker(["stop", "-t", "5", name], check=False)
        raise
    port = ""
    for line in port_output.splitlines():
        if line.startswith("127.0.0.1:"):
            port = line.rsplit(":", 1)[1]
            break
    if not port:
        _docker(["stop", "-t", "5", name], check=False)
        raise RuntimeError(f"docker port returned no IPv4 port: {port_output!r}")
    return name, port


def _wait_ready(base_url: str, timeout: int) -> dict[str, Any]:
    deadline = time.time() + timeout
    last_error = ""
    while time.time() < deadline:
        try:
            ready = _http_json(f"{base_url}/app/ready", timeout=10)
            if isinstance(ready, dict) and ready.get("appVersion"):
                bridge = ready.get("bridge")
                bridge_ready = (
                    isinstance(bridge, Mapping)
                    and bool(bridge.get("alive"))
                    and bool(bridge.get("listening"))
                )
                if ready.get("startupReady") is True and bridge_ready:
                    # The gateway answers before the internal bridge finishes
                    # binding; a probe sent now can get a 504 bridge_degraded.
                    time.sleep(2)
                    return ready
                last_error = (
                    f"app not ready: startupReady={ready.get('startupReady')!r} bridge={bridge!r}"
                )
            else:
                last_error = f"unexpected /app/ready payload: {ready!r}"
        except RuntimeError as exc:
            last_error = str(exc)
        time.sleep(2)
    raise RuntimeError(f"app did not become ready in {timeout}s: {last_error}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default=DEFAULT_IMAGE, help="image to start")
    parser.add_argument("--min-version", default=MIN_VERSION, help="minimum app version")
    parser.add_argument("--rows", type=Path, default=DEFAULT_ROWS, help="13-row plan JSON")
    parser.add_argument("--timeout", type=int, default=180, help="seconds to wait for ready")
    parser.add_argument("--out", type=Path, help="write the JSON receipt here")
    parser.add_argument("--pull", action="store_true", help="pull the image first")
    parser.add_argument("--keep", action="store_true", help="keep the temp data dir")
    args = parser.parse_args(argv)

    stop: list[str] = []
    route_probes, rows = load_plan(args.rows)
    stop.extend(f"rows: {problem}" for problem in rows.get("problems") or [])
    if args.pull:
        _docker(["pull", args.image], timeout=900)

    data_dir = Path(tempfile.mkdtemp(prefix="baluffo-route-truth-"))
    container = ""
    app_version = ""
    probes: list[dict[str, Any]] = []
    try:
        container, port = _start_container(args.image, data_dir)
        base_url = f"http://127.0.0.1:{port}"
        ready = _wait_ready(base_url, args.timeout)
        app_version = str(ready.get("appVersion") or "")
        if not version_at_least(app_version, args.min_version):
            stop.append(
                f"app version {app_version or '(missing)'} is below {args.min_version}; "
                "this build does not carry the manual-add route fix"
            )
        probes = run_probes(base_url, [*route_probes, *CONTROL_PROBES])
        for probe in probes:
            if not probe["ok"]:
                stop.append(f"{probe['name']}: " + "; ".join(probe["problems"]))
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        stop.append(str(exc))
    finally:
        if container:
            _docker(["stop", "-t", "5", container], check=False)
        if args.keep:
            print(f"kept data dir: {data_dir}", file=sys.stderr)
        else:
            shutil.rmtree(data_dir, ignore_errors=True)

    receipt = {
        "image": args.image,
        "minVersion": args.min_version,
        "appVersion": app_version,
        "rows": rows,
        "probes": probes,
        "stopReasons": stop,
        "passed": not stop,
    }
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(receipt, indent=2))
    return 0 if not stop else 1


if __name__ == "__main__":
    raise SystemExit(main())
