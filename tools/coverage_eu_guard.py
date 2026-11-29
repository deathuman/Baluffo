#!/usr/bin/env python3
"""Flag registered EU Greenhouse boards that answer 404 on both endpoints.

The EU host migration made ``job-boards.eu.greenhouse.io`` rows first-class, but a
registered slug can disappear while the host stays healthy: Kambi and Growe stayed
enabled after both their EU and US board pages returned 404. This guard probes every
active EU Greenhouse row at the endpoint the fetcher would read and at its board
root, and exits non-zero only when both answer 404/410.

A known-good EU control runs first. A failed control is reported as ``blocked`` and
nothing is flagged: a dead control means the probe is broken, not that every board
is gone.

Usage:
  python tools/coverage_eu_guard.py
  python tools/coverage_eu_guard.py --seed data/defaults/source-registry-active.seed.json \\
      --json-out _out/coverage/eu-board-guard.json
"""

from __future__ import annotations

import argparse
import json
import ssl
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.jobs.common.greenhouse_identity import (  # noqa: E402
    GREENHOUSE_BOARD_HOST_REGIONS,
    greenhouse_row_api_url,
)
from src.jobs.text_utils import clean_text  # noqa: E402

try:  # certifi-anchored TLS: bare urllib fails hosts the pipeline fetches fine.
    import certifi

    _SSL_CTX: ssl.SSLContext = ssl.create_default_context(cafile=certifi.where())
except Exception:  # pragma: no cover - fallback only
    _SSL_CTX = ssl.create_default_context()

DEFAULT_SEED = _ROOT / "data/defaults/source-registry-active.seed.json"
EU_BOARD_HOST = "job-boards.eu.greenhouse.io"
CONTROL_TENANT = "evoplaygames"
CONTROL_ROOT = f"https://{EU_BOARD_HOST}/{CONTROL_TENANT}"
CONTROL_API = f"https://boards.eu.greenhouse.io/v1/boards/{CONTROL_TENANT}/jobs?content=true"
TERMINAL_STATUSES = frozenset({404, 410})
USER_AGENT = "baluffo-eu-board-guard"

HttpGet = Callable[..., tuple[int, str]]


def http_get(url: str, *, timeout: float = 40.0, attempts: int = 3) -> tuple[int, str]:
    """GET with bounded retries; a 4xx is an answer and is not retried."""
    last: tuple[int, str] = (0, "")
    for attempt in range(attempts):
        request = urllib.request.Request(
            url, headers={"User-Agent": USER_AGENT, "Accept": "application/json,text/html,*/*"}
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout, context=_SSL_CTX) as response:
                return int(response.status), response.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as exc:
            last = (int(exc.code), "")
            if 400 <= int(exc.code) < 500:
                return last
        except Exception:  # noqa: BLE001 - DNS/TLS/timeouts are inconclusive, not dead boards
            last = (0, "")
        if attempt + 1 < attempts:
            time.sleep(1.5 * (attempt + 1))
    return last


def _tenant(row: dict[str, Any]) -> str:
    return clean_text(row.get("tenant")) or clean_text(row.get("slug"))


def _row_host(row: dict[str, Any]) -> str:
    return clean_text(row.get("host")).lower().rstrip(".") or EU_BOARD_HOST


def is_registered_eu_board(row: dict[str, Any]) -> bool:
    """True for an enabled, active Greenhouse row the EU API serves."""
    if str(row.get("adapter") or "").strip().lower() != "greenhouse":
        return False
    if row.get("enabledByDefault") is not True:
        return False
    if str(row.get("registryState") or "active").strip().lower() != "active":
        return False
    tenant = _tenant(row)
    if not tenant:
        return False
    api_host = urlparse(greenhouse_row_api_url(tenant, row)).netloc.lower()
    return GREENHOUSE_BOARD_HOST_REGIONS.get(api_host) == "eu"


def _probe(row: dict[str, Any], http_get_fn: HttpGet, timeout: float) -> dict[str, Any]:
    tenant = _tenant(row)
    api_url = greenhouse_row_api_url(tenant, row)
    root_url = f"https://{_row_host(row)}/{tenant}"
    api_status, _ = http_get_fn(api_url, timeout=timeout)
    root_status, _ = http_get_fn(root_url, timeout=timeout)
    return {
        "name": clean_text(row.get("name")) or tenant,
        "tenant": tenant,
        "apiUrl": api_url,
        "rootUrl": root_url,
        "apiStatus": api_status,
        "rootStatus": root_status,
    }


def _control_row() -> dict[str, Any]:
    return {
        "adapter": "greenhouse",
        "host": EU_BOARD_HOST,
        "tenant": CONTROL_TENANT,
        "slug": CONTROL_TENANT,
        "enabledByDefault": True,
        "registryState": "active",
    }


def _classify(board: dict[str, Any]) -> str:
    api_terminal = board["apiStatus"] in TERMINAL_STATUSES
    root_terminal = board["rootStatus"] in TERMINAL_STATUSES
    if api_terminal and root_terminal:
        return "flagged"
    if api_terminal or root_terminal:
        return "review"
    if board["apiStatus"] == 200 and board["rootStatus"] == 200:
        return "ok"
    return "inconclusive"


def evaluate(
    rows: Sequence[dict[str, Any]],
    *,
    http_get_fn: HttpGet = http_get,
    timeout: float = 40.0,
) -> dict[str, Any]:
    """Probe the control and every registered EU board; bucket the verdicts."""
    control = _probe(_control_row(), http_get_fn, timeout)
    blocked = control["apiStatus"] != 200 or control["rootStatus"] != 200
    report: dict[str, Any] = {
        "control": control,
        "blocked": blocked,
        "boards": [],
        "flagged": [],
        "review": [],
        "inconclusive": [],
        "ok": [],
    }
    if blocked:
        return report
    for row in rows:
        if not is_registered_eu_board(row):
            continue
        board = _probe(row, http_get_fn, timeout)
        verdict = _classify(board)
        board["classification"] = verdict
        report["boards"].append(board)
        report[verdict].append(board)
    return report


def render(report: dict[str, Any]) -> str:
    control = report["control"]
    lines = [
        "EU Greenhouse guard",
        f"  control {CONTROL_TENANT}: api={control['apiStatus']} root={control['rootStatus']}",
    ]
    if report["blocked"]:
        lines.append(
            "BLOCKED: the known-good EU control failed, so no board verdict is trustworthy"
        )
        return "\n".join(lines)
    lines.append(f"  registered EU boards probed: {len(report['boards'])}")
    for bucket in ("flagged", "review", "inconclusive"):
        for board in report[bucket]:
            lines.append(
                f"  {bucket.upper():<12} {board['tenant']}: "
                f"api={board['apiStatus']} root={board['rootStatus']}"
            )
    if not report["flagged"]:
        lines.append("  no registered EU board returned 404/410 on both endpoints")
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=Path, default=DEFAULT_SEED, help="registry seed JSON")
    parser.add_argument("--json-out", type=Path, help="write the full report here")
    parser.add_argument("--timeout", type=float, default=40.0)
    args = parser.parse_args(argv)

    rows = json.loads(args.seed.read_text(encoding="utf-8"))
    report = evaluate(rows, timeout=args.timeout)
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(render(report))
    if report["blocked"]:
        return 2
    return 1 if report["flagged"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
