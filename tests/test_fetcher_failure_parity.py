"""Pin the Admin panel's failure buckets to the bridge's Python port.

``frontend/admin/domain/progress.js`` derives the buckets the Fetcher tab shows from
the full report, and ``src/fetcher_metrics.summarize_failure_report`` re-implements the
same classification for ``/ops/fetcher-metrics``, which the Ops panel reads instead of
the report. Two implementations of one rule drift silently, so this test runs one
fixture (``tests/fixtures/fetcher-failure-parity-report.json``, executed under node by
``tests/helpers/fetcher_failure_parity.mjs``) through both and requires identical output.
Its ``regex-alternatives`` case holds one source per regex alternative and per provider
adapter, so a new alternative needs its own line there.

A machine without node cannot run the comparison: in CI that is a failure, because a
skipped guard is indistinguishable from a passing one, and locally it is a skip so a
checkout without a JS toolchain still runs the rest of the suite.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any, cast

import pytest

from src.fetcher_metrics import summarize_failure_report

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "fetcher-failure-parity-report.json"
NODE_HELPER = ROOT / "tests" / "helpers" / "fetcher_failure_parity.mjs"


def _running_in_ci() -> bool:
    return any(
        os.environ.get(name, "").strip().lower() in {"1", "true"}
        for name in ("CI", "GITHUB_ACTIONS")
    )


def _panel_summaries() -> list[dict[str, Any]]:
    node = shutil.which("node")
    if not node:
        reason = "node is not installed, so the Admin panel failure summary cannot run"
        if _running_in_ci():
            pytest.fail(f"{reason}; CI must provide node for this parity guard")
        pytest.skip(f"{reason}; skipping the cross-language check on this machine")
    # Narrow explicitly: the Lint job's mypy does not always see pytest's
    # NoReturn annotations, so the guard above alone leaves `node` optional.
    assert node, "node must be on PATH once the skip guard has run"
    result = subprocess.run(
        [node, str(NODE_HELPER), str(FIXTURE)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr or result.stdout
    return cast(list[dict[str, Any]], json.loads(result.stdout))


def test_failure_buckets_match_the_admin_panel() -> None:
    cases = json.loads(FIXTURE.read_text(encoding="utf-8"))["cases"]
    panel_summaries = _panel_summaries()

    for case, panel_summary in zip(cases, panel_summaries, strict=True):
        bridge_summary = summarize_failure_report(case["report"])
        assert bridge_summary == panel_summary, f"failure-bucket drift in {case['name']!r}"
