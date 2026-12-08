"""CI settings that only exist as workflow YAML or pytest config.

Removing one leaves the suite green locally until a release: the coverage floor
stops failing the Tests lane, an unregistered marker widens the Linux lane's
`not windows` filter, or a release AppImage builds with a signing key that no
client can verify.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
COVERAGE_LANE = (
    'python -m pytest tests -q -m "not slow" -n auto --dist=loadfile '
    "--cov=src --cov-report=term-missing --cov-fail-under=84 --color=no"
)


def _workflow_steps(name: str) -> list[dict[str, object]]:
    workflow = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8"))
    return [step for job in workflow["jobs"].values() for step in (job.get("steps") or [])]


def test_the_python_test_lane_keeps_the_coverage_floor() -> None:
    step = next(
        step
        for step in _workflow_steps("test.yml")
        if step.get("name") == "Run Python tests with coverage"
    )

    assert " ".join(str(step["run"]).split()) == COVERAGE_LANE


def test_pytest_registers_every_marker_and_the_linux_lane_excludes_windows() -> None:
    pytest_ini = (ROOT / "pytest.ini").read_text(encoding="utf-8")

    assert re.search(r"^addopts = .*--strict-markers$", pytest_ini, re.MULTILINE)
    assert re.search(r"^    windows: ", pytest_ini, re.MULTILINE)

    scripts = json.loads((ROOT / "package.json").read_text(encoding="utf-8"))["scripts"]
    assert scripts["test:py:linux"] == (
        "npm run check:python-version && python -m pytest tests -q -m "
        '"not slow and not packaging and not release and not windows" '
        "--color=no --basetemp=.tmp/pytest/basetemp"
    )


def test_linux_release_build_fails_on_missing_update_signing_secrets() -> None:
    """An AppImage whose manifest cannot be signed must fail before the build.

    The lane signs its own desktop update manifest, so an empty key id or key
    used to sail past an echo-only \"check\" and only fail minutes later in the
    signing step. The release branch must inspect both secrets and exit non-zero.
    """
    content = (ROOT / ".github" / "workflows" / "build-linux.yml").read_text(encoding="utf-8")
    step = content.split("- name: Check tagged build secrets", 1)[1].split("- name: Lint", 1)[0]

    assert "github.ref_type == 'tag' || inputs.release_tag != ''" in step
    assert 'if [ "$is_release" != "true" ]; then' in step
    assert (
        "for name in BALUFFO_DESKTOP_UPDATE_KEY_ID BALUFFO_DESKTOP_UPDATE_PRIVATE_KEY_B64; do"
    ) in step
    assert 'if [ -z "$(printenv "$name")" ]; then' in step
    assert "::error::release build is missing $name" in step
    assert "missing=1" in step
    assert 'exit "$missing"' in step
