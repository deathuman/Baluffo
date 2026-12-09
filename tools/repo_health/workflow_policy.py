import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.resolve_release_assets import channel_assets as _channel_assets  # noqa: E402


def test_release_workflow_uses_canonical_test_entrypoints() -> None:
    root = ROOT
    workflow_path = root / ".github" / "workflows" / "build-portable-exe.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")

    for expected_command in (
        "npm run test:frontend:unit",
        "npm run test:py:extended",
        "npm run test:frontend:packaged",
        "npm run test:frontend:packaged:update-panel-gate",
        "npm run test:frontend:packaged:admin-startup",
        "npm run test:frontend:packaged:admin-active-run",
        "npm run test:frontend:packaged:fetch-evidence",
        "npm run test:frontend:packaged:sync-rehearsal",
        "npm run test:frontend:packaged:update-rehearsal",
        "npm run test:frontend:packaged:orphan-reclaim-rehearsal",
        "npm run test:frontend:packaged:browser-job-rehearsal",
        "npm run test:frontend:packaged:desktop-lifecycle-rehearsal",
        "npm run test:frontend:packaged:active-task-close-rehearsal",
        "npm run test:frontend:packaged:task-abort-schedule-rehearsal",
        "npm run test:frontend:packaged:first-run",
        "npm run test:frontend:packaged:jobs-feed-recovery",
        "npm run test:frontend:packaged:jobs-pipeline",
        "npm run probe:desktop:startup:jobs:cold",
        "python scripts/build_ship_bundle.py",
        "python scripts/build_desktop_update_release.py",
    ):
        assert expected_command in workflow_text, (
            f"{workflow_path.name} should invoke `{expected_command}`."
        )

    for forbidden_command in (
        "node tests/frontend/unit/all.test.mjs",
        "Sync test manifest",
        "npm run sync:test-manifest",
        "scripts/sync_frontend_unit_manifest.mjs",
        'py -3.13 -m unittest discover -s tests -p "test_*.py" -v',
        "py -3.13 scripts/packaged_desktop_smoke.py",
        "python scripts/packaged_desktop_smoke.py",
        "py -3.13 scripts/build_ship_bundle.py",
        "Set-Content -Path release-notes.md",
    ):
        assert forbidden_command not in workflow_text, (
            f"{workflow_path.name} should route release-gate test lanes through their canonical npm scripts instead of duplicating raw commands."
        )


def test_lint_workflow_uses_canonical_precommit_entrypoints() -> None:
    root = ROOT
    workflow_path = root / ".github" / "workflows" / "lint.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")
    package_path = root / "package.json"
    package_text = package_path.read_text(encoding="utf-8")

    assert "lint:precommit:ci" in workflow_text, (
        f"{workflow_path.name} should run the CI pre-commit entrypoint."
    )
    assert "pre-commit run --all-files" not in workflow_text, (
        f"{workflow_path.name} should not embed the raw full-repo pre-commit command."
    )
    assert "--exclude-root data" in package_text, (
        f"{package_path.name} should route the CI pre-commit entrypoint through the data exclusion."
    )
    install_lines = [line for line in workflow_text.splitlines() if "pip install" in line]
    assert any("-r requirements-lock.txt" in line for line in install_lines), (
        f"{workflow_path.name} should install the pinned runtime lock before running lint."
    )
    assert any("pre-commit" in line and "pip-audit==" in line for line in install_lines), (
        f"{workflow_path.name} should install pre-commit and a pinned pip-audit beside them."
    )
    for forbidden_bare_install in (
        "pre-commit mypy",
        "requirements-lock.txt mypy",
    ):
        assert forbidden_bare_install not in workflow_text, (
            f"{workflow_path.name} must not install bare mypy: it is pinned in "
            "requirements-lock.txt and a bare install shadows the pin with latest "
            "(2026-09 drift; same shape as the ruff 0.16.7 environment drift)."
        )
    assert "npm run security:python" in workflow_text, (
        f"{workflow_path.name} should run the Python dependency security audit."
    )
    assert "npm run security:js" in workflow_text, (
        f"{workflow_path.name} should run the JavaScript dependency security audit "
        "so npm advisories surface on PRs and main pushes, not only on release "
        "pushes when Dependabot rescans the default-branch manifest."
    )
    assert "ruff==0.17.6" in (root / "requirements-lock.txt").read_text(encoding="utf-8")


_TEST_TOOLING_REQUIREMENTS = "requirements-test.txt"
# A consumer runs pytest or the repo-wide type check (the npm aliases expand to those).
# `pytest` and `npm run ...` count only in command position, so `echo pytest` does not;
# `python -m pytest` matches anywhere because the interpreter spelling is unambiguous.
_TEST_TOOLING_CONSUMER = re.compile(
    r"(?m)(?:^|&&|\|\||[;|])\s*(?:pytest(?![\w.-])"
    r"|npm run (?:test:py[\w:-]*|typecheck:py|verify|release:preflight[\w:-]*))"
    r"|(?<![\w.-])(?:python[\d.]*|py)(?:\s+-[\d.]+)?\s+-m\s+pytest\b"
)
_BARE_TEST_PACKAGE_INSTALL = re.compile(
    r"\bpip3?\s+install\b[^&\n|;]*(?<![\w./-])(pytest(?:-cov|-xdist)?)(?![\w.-])",
    re.IGNORECASE,
)


def _job_commands(workflow_path: Path) -> dict[str, str]:
    """Map each job id to its run commands, with comments dropped and continuations joined.

    Parsing keeps the check job-level: a two-job file could otherwise pass because only the
    first job installs the pinned file.
    """
    payload = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs") if isinstance(payload, dict) else None
    assert isinstance(jobs, dict) and jobs, f"{workflow_path.name} should declare jobs."
    commands: dict[str, str] = {}
    for job_id, job in jobs.items():
        steps = job.get("steps") if isinstance(job, dict) else None
        # A `#` at a word start comments out the rest of its line, as it does in the shell.
        scripts = [
            re.sub(r"(?m)(?:^|\s)#.*$", "", step["run"])
            for step in steps or []
            if isinstance(step, dict) and isinstance(step.get("run"), str)
        ]
        commands[str(job_id)] = re.sub(r"\\\n\s*", " ", "\n".join(scripts))
    return commands


def _test_tooling_pins() -> set[str]:
    """The exact pins in requirements-test.txt; the runtime lock carries none of them."""
    lock_text = (ROOT / "requirements-lock.txt").read_text(encoding="utf-8").lower()
    assert not re.search(r"(?m)^pytest", lock_text), (
        "requirements-lock.txt must stay runtime/shipping-only; test tooling is pinned in "
        f"{_TEST_TOOLING_REQUIREMENTS}."
    )
    pins: set[str] = set()
    text = (ROOT / _TEST_TOOLING_REQUIREMENTS).read_text(encoding="utf-8")
    for number, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.split("#", 1)[0].strip()
        if not line:
            continue
        match = re.fullmatch(r"([A-Za-z0-9][A-Za-z0-9_.-]*)==[0-9][^\s;*,]*", line)
        assert match, (
            f"{_TEST_TOOLING_REQUIREMENTS} line {number} must pin exactly as "
            f"name==version: {raw_line!r}"
        )
        name = match.group(1).lower().replace("_", "-")
        assert name not in pins, f"{_TEST_TOOLING_REQUIREMENTS} pins {name} more than once."
        pins.add(name)
    return pins


def test_ci_test_tooling_is_pinned_and_every_consumer_installs_it() -> None:
    """Every job that runs pytest or the type check installs the exact-pinned tooling.

    pytest's NoReturn stubs are type-check input for the merge-blocking Lint job, so the pin
    cannot float. Consumers are discovered per job, so a new job that runs the suite fails
    here until it installs the file.
    """
    pins = _test_tooling_pins()
    assert "pytest" in pins, f"{_TEST_TOOLING_REQUIREMENTS} should pin pytest itself."

    workflows = ROOT / ".github" / "workflows"
    consumers: set[str] = set()
    for workflow_path in sorted([*workflows.glob("*.yml"), *workflows.glob("*.yaml")]):
        for job_id, commands in _job_commands(workflow_path).items():
            label = f"{workflow_path.name}:{job_id}"
            inline_install = _BARE_TEST_PACKAGE_INSTALL.search(commands)
            assert inline_install is None, (
                f"{label} installs `{inline_install.group(1)}` by name instead of through "
                f"{_TEST_TOOLING_REQUIREMENTS}, a second source of truth that can drift."
            )
            if _TEST_TOOLING_CONSUMER.search(commands):
                consumers.add(label)
                assert f"-r {_TEST_TOOLING_REQUIREMENTS}" in commands, (
                    f"{label} runs pytest or the type check but does not install "
                    f"{_TEST_TOOLING_REQUIREMENTS}."
                )

    assert "lint.yml:lint" in consumers, (
        "The merge-blocking Lint job runs `npm run typecheck:py` and must be discovered as a "
        "test-tooling consumer; otherwise this guard does not protect the lane the pin is for."
    )


def test_package_json_exposes_js_security_audit_entrypoint(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    script = package["scripts"]["security:js"]
    allowlist = repo_root / "tools" / "security" / "npm-audit-allowlist.json"
    dependabot = repo_root / ".github" / "dependabot.yml"
    lint_workflow = (repo_root / ".github" / "workflows" / "lint.yml").read_text(encoding="utf-8")

    assert script == "python scripts/js_security_audit.py"
    assert allowlist.is_file(), (
        "The npm-audit allowlist must exist so accepted advisories stay visible "
        "and expiry-enforced, mirroring the pip-audit allowlist contract."
    )
    assert dependabot.is_file(), (
        ".github/dependabot.yml must register the npm ecosystem so Dependabot "
        "previews alerts on PRs and opens version-update PRs."
    )
    assert "package-ecosystem" in dependabot.read_text(encoding="utf-8")
    assert "Run JavaScript dependency security audit" in lint_workflow, (
        "lint.yml must run the JavaScript dependency security audit beside the Python lane."
    )


def test_lint_workflow_runs_for_every_pull_request(repo_root: Path) -> None:
    """A stacked PR's base is a feature branch, so a main-only filter skips the gate.

    Real case: a docs PR based on another PR's branch ran only `validate`, because
    lint.yml limited `pull_request` to `main`. The gate that would have run the
    pre-commit checks was never scheduled, and nothing in the checks said so.
    """
    workflow_text = (repo_root / ".github" / "workflows" / "lint.yml").read_text(encoding="utf-8")
    assert "pull_request:" in workflow_text, "lint.yml should run on pull requests."
    assert not re.search(r"pull_request:\s*\n\s+branches:", workflow_text), (
        "lint.yml's pull_request trigger must not filter base branches: a stacked PR targets "
        "a feature branch and would otherwise run only `validate`, never the Pre-commit gate."
    )


def test_github_workflows_use_project_node_runtime_and_playwright_bridge_owner(
    repo_root: Path,
) -> None:
    workflows = sorted((repo_root / ".github" / "workflows").glob("*.yml"))
    workflow_text_by_path = {path: path.read_text(encoding="utf-8") for path in workflows}
    setup_node_workflows = [
        path
        for path, workflow_text in workflow_text_by_path.items()
        if "actions/setup-node" in workflow_text
    ]
    assert setup_node_workflows, "At least one workflow should configure Node."

    for workflow_path in setup_node_workflows:
        workflow_text = workflow_text_by_path[workflow_path]
        assert (
            'node-version: "25.8.0"' in workflow_text or "node-version: '25.8.0'" in workflow_text
        ), f"{workflow_path.relative_to(repo_root)} should pin project Node to 25.8.0."
        assert "FORCE_JAVASCRIPT_ACTIONS_TO_NODE24: true" in workflow_text, (
            f"{workflow_path.relative_to(repo_root)} should keep GitHub JavaScript actions on Node 24."
        )

    release_workflow_text = workflow_text_by_path[
        repo_root / ".github" / "workflows" / "build-portable-exe.yml"
    ]
    assert "runs-on: windows-2022" in release_workflow_text
    assert "runs-on: windows-latest" not in release_workflow_text

    forbidden_node20_actions = (
        "actions/upload-artifact@v4",
        "actions/setup-python@v5",
        "actions/setup-node@v5",
        "actions/checkout@v4",
        "softprops/action-gh-release@v2",
    )
    for workflow_path, workflow_text in workflow_text_by_path.items():
        for action_ref in forbidden_node20_actions:
            assert action_ref not in workflow_text, (
                f"{workflow_path.relative_to(repo_root)} should not use Node 20-era action {action_ref}."
            )

    test_workflow_text = (repo_root / ".github" / "workflows" / "test.yml").read_text(
        encoding="utf-8"
    )
    assert "sleep 15" not in test_workflow_text
    assert "npm run dev:bridge &" not in test_workflow_text
    assert "Wait for bridge readiness" not in test_workflow_text
    assert "npm run test:smoke" in test_workflow_text
    playwright_config = (repo_root / "playwright.config.js").read_text(encoding="utf-8")
    assert 'globalSetup: "./tests/frontend/global-setup.js"' in playwright_config
    assert 'globalTeardown: "./tests/frontend/global-teardown.js"' in playwright_config

    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    assert package["engines"]["node"] == "25.8.0"


def _playwright_install_markers(repo_root: Path) -> tuple[str, str, str]:
    """Return the Python revision, Node revision, and Node install command markers."""
    requirements = (repo_root / "requirements-lock.txt").read_text(encoding="utf-8")
    package_lock = (repo_root / "package-lock.json").read_text(encoding="utf-8")
    python_pin = ""
    for line in requirements.splitlines():
        if line.startswith("playwright=="):
            python_pin = line.split("==", 1)[1].strip()
            break
    assert python_pin, "requirements-lock.txt should pin the Python Playwright version."
    assert '"@playwright/test": "1.63.0"' in package_lock, (
        "package-lock.json should pin the Node Playwright test runner the unit suite imports."
    )
    return python_pin, "1.63.0", "npx playwright install"


def test_release_workflow_installs_both_playwright_runtimes(repo_root: Path) -> None:
    """The Windows release workflow must satisfy both Playwright consumers.

    The portable builder imports Python Playwright, while two tracked frontend unit
    tests launch Node Playwright (``tests/frontend/unit/admin-authoritative-hydration-smoke.test.mjs``
    and ``tests/frontend/unit/admin-schedule-partial-hydration-smoke.test.mjs``).
    Each runtime resolves its own browser revision, so installing only one leaves the
    other launching from an empty cache. That previously produced a 58-minute hang in
    the release-gate step instead of a fast failure.
    """
    workflow_path = repo_root / ".github" / "workflows" / "build-portable-exe.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")
    _, _, node_install = _playwright_install_markers(repo_root)

    assert "python -m playwright install chromium" in workflow_text, (
        f"{workflow_path.name} should install the Python Playwright browser used by the portable build."
    )
    assert node_install in workflow_text, (
        f"{workflow_path.name} should also install the Node Playwright browser; the frontend unit "
        "lane imports @playwright/test and cannot launch Chromium without it."
    )


def _playwright_cache_selection_script() -> str:
    """Extract the two cache-selection expressions from the release workflow.

    Reading the step out of the workflow keeps the test honest: it executes the
    shipped expression instead of a copy that can drift away from the YAML.
    """
    workflow_path = Path(__file__).resolve().parents[2] / ".github/workflows/build-portable-exe.yml"
    text = workflow_path.read_text(encoding="utf-8")
    shell_expr = re.search(r"^\s*\$shellDirs\s*=.*$", text, re.MULTILINE)
    node_expr = re.search(r"^\s*\$nodeDirs\s*=.*$", text, re.MULTILINE)
    assert shell_expr and node_expr, (
        "build-portable-exe.yml should select the Python and Node Playwright caches "
        "into $shellDirs and $nodeDirs."
    )
    return f"{shell_expr.group(0).strip()}\n{node_expr.group(0).strip()}"


def test_release_workflow_playwright_cache_guard_selects_both_consumers(repo_root: Path) -> None:
    """The Playwright cache guard must actually find the Node browser when present.

    The guard shipped as ``Get-ChildItem -Filter "chromium-*" -Exclude
    "chromium_headless_shell-*"``. On pwsh 7, ``-Exclude`` combined with ``-Filter``
    and a non-wildcard ``-Path`` silently drops every child, so the expression
    returned 0 with a real ``chromium-1243`` on disk and the release workflow threw
    "Node Playwright Chromium cache is missing" on every run. The substring-only
    assertions next to it could not see that: they check that the install commands
    are mentioned, never that the verification selects anything.

    This asserts the selection form itself, so the broken combination cannot return.
    """
    script = _playwright_cache_selection_script()
    assert "-Exclude" not in script, (
        "Get-ChildItem -Exclude combined with -Filter and a literal -Path drops every "
        "child on pwsh 7, which made the Playwright cache guard throw unconditionally. "
        "Select with Where-Object -like/-notlike instead."
    )
    assert "chromium_headless_shell-" in script, (
        "The cache guard must recognise the Python Playwright headless shell directory."
    )
    assert "chromium-" in script, (
        "The cache guard must recognise the Node Playwright chromium directory."
    )


def test_release_workflow_playwright_cache_guard_passes_and_fails_correctly(
    repo_root: Path,
) -> None:
    """Exercise the shipped guard both ways: it must pass on a full cache and fail without Node.

    A gate that has only ever been observed passing proves nothing, so this drives
    the real expression from the workflow against synthetic cache layouts.

    Windows-only: the defect is PowerShell's ``-Exclude`` handling, which is
    evaluated by a real PowerShell. Returns early elsewhere rather than importing
    pytest, because the CI Lint lane runs the guardrail group without pytest
    installed and a module-level import would break the whole group there.
    """
    if sys.platform != "win32":
        return

    script = _playwright_cache_selection_script()
    pwsh = shutil.which("pwsh") or shutil.which("powershell")
    if not pwsh:
        return

    def _select(cache_root: Path) -> tuple[int, int]:
        completed = subprocess.run(
            [
                pwsh,
                "-NoProfile",
                "-Command",
                f"$installed = @(Get-ChildItem -Path '{cache_root}' -Directory "
                f"-ErrorAction SilentlyContinue)\n{script}\n"
                'Write-Output "$($shellDirs.Count) $($nodeDirs.Count)"',
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        shell_count, node_count = completed.stdout.split()
        return int(shell_count), int(node_count)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        full = root / "full"
        (full / "chromium-1243").mkdir(parents=True)
        (full / "chromium_headless_shell-1243").mkdir()
        (full / "ffmpeg-1011").mkdir()
        assert _select(full) == (1, 1), "Guard must find both consumers on a complete cache."

        python_only = root / "python-only"
        (python_only / "chromium_headless_shell-1243").mkdir(parents=True)
        assert _select(python_only) == (1, 0), (
            "Guard must fail when the Node Playwright browser is missing, or the frontend "
            "unit lane hangs for an hour instead of failing fast."
        )


def test_workflows_running_frontend_unit_install_node_playwright(repo_root: Path) -> None:
    """Any workflow that runs the frontend unit lane must install the Node browser."""
    workflows = sorted((repo_root / ".github" / "workflows").glob("*.yml"))
    _, _, node_install = _playwright_install_markers(repo_root)
    unit_lanes = ("npm run test:frontend:unit", "npm run test:unit", "npm run test:smoke")

    checked = 0
    for workflow_path in workflows:
        workflow_text = workflow_path.read_text(encoding="utf-8")
        if not any(lane in workflow_text for lane in unit_lanes):
            continue
        checked += 1
        assert (
            "npx playwright install" in workflow_text
            or "playwright install --with-deps" in workflow_text
        ), (
            f"{workflow_path.relative_to(repo_root)} runs the frontend unit lane but never installs "
            f"the Node Playwright browser (`{node_install}`); browser-backed unit tests will hang "
            "instead of failing."
        )
    assert checked, "Expected at least one workflow to run the frontend unit lane."


def test_release_workflow_passes_ship_zip_to_update_manifest(repo_root: Path) -> None:
    """The release manifest must carry the ship recovery artifact, not just the portable ZIP.

    ``docs/RELEASE.md`` requires the portable ZIP, ship recovery ZIP, and manifest to
    publish together, and ``tests/test_build_desktop_update_release.py`` proves the
    builder supports ``--ship-zip``. Omitting the flag ships a manifest with no
    ``ship_recovery_artifact`` while the release still advertises one.
    """
    workflow_path = repo_root / ".github" / "workflows" / "build-portable-exe.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")

    assert "build_desktop_update_release.py" in workflow_text, (
        f"{workflow_path.name} should build the desktop update manifest."
    )
    assert "--ship-zip" in workflow_text, (
        f"{workflow_path.name} builds a ship bundle but does not pass `--ship-zip`, so the published "
        "desktop update manifest would omit `ship_recovery_artifact`."
    )
    assert "--portable-zip" not in workflow_text, (
        f"{workflow_path.name} should rely on the builder's versioned default portable ZIP rather "
        "than hardcoding a path."
    )


def test_release_workflow_bounds_release_gate_runtime(repo_root: Path) -> None:
    """A hung release gate must fail in minutes, not consume an hour of runner time.

    The gate step runs a browser-backed unit lane plus a long packaged-smoke sequence.
    Without a bound, a leaked listener left the runner idle for 58 minutes before manual
    cancellation produced any artifact.
    """
    workflow_path = repo_root / ".github" / "workflows" / "build-portable-exe.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")

    assert "timeout-minutes:" in workflow_text, (
        f"{workflow_path.name} should bound the release-gate step so a hang fails quickly "
        "with uploaded artifacts instead of running until manual cancellation."
    )
    assert "if-no-files-found: ignore" in workflow_text, (
        f"{workflow_path.name} should tolerate a missing smoke report; a bounded timeout can "
        "cancel a step before it writes one."
    )


def test_release_workflow_uploads_smoke_artifacts_when_cancelled(repo_root: Path) -> None:
    """The artifact upload must be reachable when a hung gate is cancelled.

    GitHub's ``failure()`` is **false** on cancellation, so a condition of the form
    ``failure() && (... || cancelled())`` can never fire on the cancelled case it was
    written for. Cancelled run 35624613484 shows the consequence: the gate ran 57
    minutes, concluded ``cancelled``, and the upload was ``skipped`` -- leaving no
    artifact to diagnose. The condition must therefore be reachable without
    ``failure()`` being true, and must still avoid uploading on a green run.
    """
    workflow_path = repo_root / ".github" / "workflows" / "build-portable-exe.yml"
    workflow_text = workflow_path.read_text(encoding="utf-8")

    upload_block = _guard_step_block(workflow_text, "Upload smoke test artifacts on failure")
    assert upload_block, (
        f"{workflow_path.name} should keep a smoke-artifact upload step for failed or "
        "cancelled release gates."
    )

    condition = _guard_step_condition(upload_block)
    assert condition, f"{workflow_path.name} upload step should declare an `if:` condition."

    # `failure() &&` as the outer operator makes every trailing `cancelled()` unreachable.
    assert not re.search(r"failure\(\)\s*&&", condition), (
        f"{workflow_path.name} upload condition must not use `failure() &&` as its outer "
        "operator: `failure()` is false on cancellation, so the cancelled path is dead "
        "code. Use `always()` with an outcome check."
    )
    assert "always()" in condition, (
        f"{workflow_path.name} upload condition should use `always()` so it is evaluated "
        "on cancelled runs as well as failed ones."
    )
    assert "success" in condition, (
        f"{workflow_path.name} upload condition should exclude green runs (for example "
        "`steps.release_gates.outcome != 'success'`) so every successful release does not "
        "attach smoke artifacts."
    )


def _guard_step_block(workflow_text: str, step_name: str) -> str:
    """Return the YAML text of one named step, up to the next step or job boundary."""
    lines = workflow_text.splitlines()
    start = None
    for index, line in enumerate(lines):
        if line.strip() == f"- name: {step_name}":
            start = index
            break
    if start is None:
        return ""
    block: list[str] = []
    for line in lines[start + 1 :]:
        if re.match(r"^\s*- name: ", line):
            break
        block.append(line)
    return "\n".join(block)


def _guard_step_condition(step_block: str) -> str:
    """Return the `if:` expression of a step block, with the `${{ }}` wrapper stripped."""
    for line in step_block.splitlines():
        stripped = line.strip()
        if stripped.startswith("if:"):
            expression = stripped[len("if:") :].strip()
            match = re.fullmatch(r"\$\{\{\s*(.*?)\s*\}\}", expression, re.DOTALL)
            return match.group(1) if match else expression
    return ""


def test_precommit_gate_excludes_tracked_runtime_data(repo_root: Path) -> None:
    """The local changed-mode gate must ignore tracked runtime artifacts.

    The app rewrites these files during normal local use, and they are canonical
    (`git ls-files data/`), so they are never deleted. CI scopes the same gate with
    `--exclude-root data`; without an equivalent local list, `end-of-file-fixer`
    rewrites them and the changed-mode gate fails on files the developer never touched,
    blocking any commit made while the app had been running.
    """
    gate_text = (repo_root / "scripts" / "precommit_gate.py").read_text(encoding="utf-8")
    for runtime_file in sorted(_runtime_written_tracked_data_files(repo_root)):
        assert f'"{runtime_file}"' in gate_text, (
            f"scripts/precommit_gate.py should exclude the tracked runtime artifact "
            f"{runtime_file} from changed-mode collection."
        )
    assert "EXCLUDED_ROOT_PREFIXES" in gate_text, (
        "scripts/precommit_gate.py should keep its excluded-root mechanism alongside the "
        "explicit runtime artifact list."
    )


def _runtime_written_tracked_data_files(repo_root: Path) -> set[str]:
    """Return the tracked ``data/`` files the changed-mode gate must ignore.

    Only tracked files are returned, since untracked runtime artifacts cannot appear in a
    `git`-driven file list. The set itself is declared rather than inferred: `src/` writes
    these through path variables, and a string-matching heuristic over `src/` produced 7
    false positives (contracts, default seeds, social config) while missing 9 real entries,
    which is worse than an explicit list with a tracked-file guard behind it.
    """
    tracked = set(_git_lines(repo_root, "ls-files", "data/"))
    return tracked & _RUNTIME_OWNED_DATA_FILES


# Files the running app rewrites that are also tracked in git, so their working-tree churn
# can reach a changed-files list. Verified against src/ writers:
#   - src/bridge/job_availability_service.py:65, src/jobs/pipeline_bootstrap.py:42-43
#   - src/bridge/routes/get_admin_ops_tab_counts.py:243 (jobs-source-state heartbeats)
#   - src/source_registry_io_paths.py:34,50,78 (gzip-backed tombstones)
#   - src/runtime_seed.py:89-104 (payload defaults for tasks/cache/report/candidates)
#
# Runtime-owned but untracked, EXCLUDED_FILES only: `data/jobs-fetch-report.json` and
# `data/desktop-startup-metrics.jsonl` are written every time the app runs and would
# otherwise churn the working tree on every session. The metrics file was deliberately
# untracked on 2026-09-26 because every desktop start rewrites it and `git status` was
# producing misleading noise. The two ledgers below followed on 2026-09-28 for the same
# reason plus size: `jobs-lifecycle-state.json` is 35.2 MB of remembered jobs whose
# committed snapshot was frozen at 2026-04-10, so every clone and CI checkout
# materialised a five-month-old memory, and `git` re-stored it on each of its 29
# committed versions (21.6 MB of the 167 MB pack). The container image never carried it:
# `.dockerignore` excludes `data/*` except contracts/ and defaults/, and the ship bundle
# seeds these paths via `seed_runtime_data` instead of copying them, so the cost was
# checkout weight, not shipped payload. It is
# runtime state per `docs/DATA_CONTRACT.md`, `src/runtime_seed.py` seeds its sibling
# `jobs-source-state.json` from code, and readers default to an empty ledger when the
# file is absent (`read_job_lifecycle_state` -> `read_json_object(state_path, {})`), so a
# fresh install starts with no memory and rebuilds it as it runs.
_RUNTIME_OWNED_DATA_FILES = frozenset(
    {
        # Tombstones stay tracked on purpose. Unlike the runtime artifacts below,
        # they have no seed: `src/runtime_seed.py` copies
        # `data/defaults/source-registry-{active,pending}.seed.json` and the URL
        # collision file, but nothing seeds tombstones. They record which source
        # URLs were already examined and rejected, and ~11 modules under `src/`
        # read them, so a fresh install with no tombstone file would start
        # re-proposing rejected boards. 33 KB is cheap enough to keep shipping.
        "data/source-registry-tombstones.json.gz",
    }
)

# Runtime-owned artifacts that must stay out of git for the reasons recorded above. They
# are still rewritten during normal use, so they must remain in
# `scripts/precommit_gate.py` EXCLUDED_FILES even though no tracked-file guard covers them.
#
# Split rule: a runtime artifact is untrackable when `src/runtime_seed.py` can create its
# starting shape from code (`payloads` covers the tasks, cache, candidates, report and
# ledger entries below) and its readers tolerate absence. A runtime artifact that carries
# accumulated curation with no seed behind it stays tracked.
_RUNTIME_OWNED_UNTRACKED_DATA_FILES = frozenset(
    {
        "data/jobs-lifecycle-state.json",
        "data/jobs-source-state.json",
        "data/jobs-fetch-report.json",
        "data/desktop-startup-metrics.jsonl",
        "data/jobs-fetch-tasks.json",
        "data/jobs-success-cache.json",
        "data/source-discovery-candidates.json",
        "data/source-discovery-report.json",
    }
)


def test_runtime_owned_data_files_are_tracked(repo_root: Path) -> None:
    """Every declared runtime-owned artifact should still be a tracked file.

    Keeps the exclusion list honest: if one of these stops being tracked (or is renamed),
    the changed-mode gate would be silently excluding a path that no longer exists while
    the real runtime artifact went missing from the list.
    """
    tracked = set(_git_lines(repo_root, "ls-files", "data/"))
    for path in sorted(_RUNTIME_OWNED_DATA_FILES):
        assert path in tracked, (
            f"{path} is declared runtime-owned but is not tracked under data/; update "
            "scripts/precommit_gate.py EXCLUDED_FILES and this list together."
        )


def test_runtime_owned_untracked_data_files_stay_untracked(repo_root: Path) -> None:
    """Deliberately untracked runtime artifacts must stay untracked and stay excluded.

    These are rewritten by normal use and are covered by the `data/*.json`/`data/*.jsonl`
    ignore rules, so a stray `git add -f` would silently re-track them — which is how a
    35 MB lifecycle snapshot frozen months earlier ended up in every clone and CI
    checkout. They stay in `EXCLUDED_FILES` because the app still rewrites
    them locally, and the changed-mode gate must keep ignoring that churn.
    """
    tracked = set(_git_lines(repo_root, "ls-files", "data/"))
    gate_text = (repo_root / "scripts" / "precommit_gate.py").read_text(encoding="utf-8")
    for path in sorted(_RUNTIME_OWNED_UNTRACKED_DATA_FILES):
        assert path not in tracked, (
            f"{path} is tracked again after being deliberately untracked; run "
            f"`git rm --cached {path}` to restore the intended runtime-owned state."
        )
        assert f'"{path}"' in gate_text, (
            f"scripts/precommit_gate.py should keep {path} in EXCLUDED_FILES: the app "
            "rewrites it at runtime, and the changed-mode gate would otherwise fail on "
            "files the developer never touched."
        )


def _git_lines(repo_root: Path, *args: str) -> list[str]:
    """Return non-empty stdout lines from a git command, or [] when it fails."""
    completed = subprocess.run(  # noqa: S603
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if completed.returncode != 0:
        return []
    return [line.strip() for line in completed.stdout.splitlines() if line.strip()]


def test_hooks_path_is_wired_and_bypass_is_prohibited(repo_root: Path) -> None:
    """The repo must route git hooks through `.githooks` and forbid `--no-verify`.

    `.githooks/pre-commit` runs the changed-mode gate and `.githooks/pre-push` runs the
    full CI-parity gate before a push to `main`. Both are advisory at the client: a
    `--no-verify` bypass leaves no detectable trace, because the fixer hooks are
    idempotent and a bypassed tree is byte-identical to a clean one. The durable control
    is CI re-running the same gate on every push to `main`, so this test asserts that
    wiring exists and that the prohibition is documented where an agent will read it.
    """
    agents = (repo_root / "AGENTS.md").read_text(encoding="utf-8")
    assert "--no-verify" in agents, "AGENTS.md should state the --no-verify prohibition explicitly."

    hook_dir = repo_root / ".githooks"
    for hook_name, gate_command in (
        ("pre-commit", "lint:precommit:changed"),
        ("pre-push", "lint:precommit:ci"),
    ):
        hook_path = hook_dir / hook_name
        assert hook_path.is_file(), f".githooks/{hook_name} should exist and be tracked."
        hook_text = hook_path.read_text(encoding="utf-8")
        assert gate_command in hook_text, (
            f".githooks/{hook_name} should run `{gate_command}` so the local gate matches CI."
        )

    # CI is the enforcement point a bypass cannot skip.
    lint_workflow = (repo_root / ".github" / "workflows" / "lint.yml").read_text(encoding="utf-8")
    assert "lint:precommit:ci" in lint_workflow, (
        "lint.yml should re-run the CI-parity gate on push, which is what actually "
        "enforces it when a local hook is bypassed."
    )


def test_precommit_gate_reports_the_failing_stage() -> None:
    """A nonzero gate exit should name the stage that produced it.

    A failing CI lint run once exited 1 after every guardrail group printed "passed",
    leaving no way to tell which stage failed from the log alone.
    """
    gate_text = (ROOT / "scripts" / "precommit_gate.py").read_text(encoding="utf-8")

    assert "_report_failing_stage" in gate_text, (
        "scripts/precommit_gate.py should report which stage failed before returning nonzero."
    )
    for stage in ("pre-commit", "repo-guardrails", "complexity-baseline"):
        assert f'"{stage}"' in gate_text, (
            f"scripts/precommit_gate.py should attribute failures to the {stage} stage."
        )


def test_lint_workflow_enforces_ruff_import_sorting() -> None:
    root = ROOT
    ruff_config = tomllib.loads((root / "ruff.toml").read_text(encoding="utf-8"))
    pre_commit_text = (root / ".pre-commit-config.yaml").read_text(encoding="utf-8")
    package = json.loads((root / "package.json").read_text(encoding="utf-8"))

    assert "I" in ruff_config["lint"]["select"]
    assert "id: ruff-check" in pre_commit_text
    assert "rev: v0.17.6" in pre_commit_text
    assert package["scripts"]["lint:precommit:ci"] == (
        "python scripts/precommit_gate.py --mode all --exclude-root data"
    )


def test_lint_workflow_enforces_source_complexity_baseline() -> None:
    root = ROOT
    baseline = json.loads(
        (root / "scripts" / "complexity_baseline.json").read_text(encoding="utf-8")
    )
    precommit_gate = (root / "scripts" / "precommit_gate.py").read_text(encoding="utf-8")

    assert baseline["ruff_version"] == "0.17.6"
    assert baseline["rule"] == "C901"
    assert baseline["threshold"] == 10
    assert baseline["scope"] == ["src"]
    assert isinstance(baseline["entries"], dict)
    assert "run_repo_guardrails()" in precommit_gate
    assert "run_complexity_baseline()" in precommit_gate


def test_package_json_exposes_repo_guardrails_entrypoint(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))

    assert package["scripts"]["lint:repo-guardrails"] == (
        "python tools/repo_health/repo_guardrails.py"
    )


def test_package_json_uses_direct_frontend_unit_discovery(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    package_text = (repo_root / "package.json").read_text(encoding="utf-8")
    workflow_text = (repo_root / ".github" / "workflows" / "build-portable-exe.yml").read_text(
        encoding="utf-8"
    )
    frontend_workflow_text = (repo_root / ".github" / "workflows" / "test.yml").read_text(
        encoding="utf-8"
    )

    assert package["scripts"]["test:frontend:unit"] == (
        'node --test --test-reporter=dot "tests/frontend/unit/*.test.mjs"'
    )
    assert package["scripts"]["test:unit"] == "npm run test:frontend:unit"
    for stale_token in (
        "check:test-manifest",
        "sync:test-manifest",
        "scripts/sync_frontend_unit_manifest.mjs",
        "tests/frontend/unit/all.test.mjs",
        "tests/frontend/unit/manifest-contract.test.mjs",
    ):
        assert stale_token not in package_text
        assert stale_token not in workflow_text
    assert "Sync test manifest" not in workflow_text
    assert 'node-version: "25.8.0"' in frontend_workflow_text


def test_package_json_exposes_python_security_audit_entrypoint(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    allowlist = repo_root / "tools" / "security" / "pip-audit-allowlist.json"

    assert package["scripts"]["security:python"] == "python scripts/security_audit.py"
    assert allowlist.is_file()


def test_pre_push_hook_uses_timed_lint_default_and_explicit_full_ci_mode() -> None:
    root = ROOT
    hook_path = root / ".githooks" / "pre-push"
    hook_text = hook_path.read_text(encoding="utf-8")
    package = json.loads((root / "package.json").read_text(encoding="utf-8"))

    assert "npm run lint:precommit:ci" in hook_text, (
        f"{hook_path.name} should invoke the lint gate before pushing to main."
    )
    assert "PRE_PUSH_FULL_CI" in hook_text, (
        f"{hook_path.name} should expose an explicit full local CI mode."
    )
    assert "PRE_PUSH_WARM_HOOKS" in hook_text, f"{hook_path.name} should expose a hook warmup mode."
    assert "phase=pre-push-start" not in hook_text, (
        f"{hook_path.name} should keep timing output dynamic rather than hardcoded as static text."
    )
    for legacy_command in (
        "npm run test:py:extended",
        "npm run test:smoke",
    ):
        assert legacy_command not in hook_text, (
            f"{hook_path.name} should not run `{legacy_command}` on the default push path."
        )

    assert package["scripts"]["prepush:warm"] == (
        "python scripts/run_pre_push_hook.py --warm-hooks"
    )
    assert package["scripts"]["prepush:full"] == ("python scripts/run_pre_push_hook.py --full-ci")


def _bash_executable() -> str | None:
    """Return a bash that honours argv/stdin, or None.

    On Windows, ``shutil.which("bash")`` can resolve to the WSL launcher
    (``C:\\Windows\\System32\\bash.exe``), which accepts ``-c`` but silently drops
    positional arguments and stdin -- so a behavioural check written against it
    passes vacuously or fails for the wrong reason. Prefer Git Bash.
    """
    for candidate in (
        r"C:\Program Files\Git\bin\bash.exe",
        r"C:\Program Files\Git\usr\bin\bash.exe",
    ):
        if Path(candidate).is_file():
            return candidate
    found = shutil.which("bash")
    if not found:
        return None
    normalized = Path(found).as_posix().lower()
    if "system32/bash" in normalized or "system32\\bash" in normalized:
        # The WSL launcher drops argv/stdin; fall back to no behavioural check.
        return None
    return found


def test_pre_push_hook_gates_release_tags(repo_root: Path) -> None:
    """A release-tag push must run the same gate as a push to main.

    The hook's ref-detection loop only matched ``refs/heads/main``, so
    ``git push origin vX.Y.Z`` matched no case and ran no gate at all -- measured
    at 104 ms on the real v0.3.0 tag push. A tag publishes the GitHub release,
    the signed desktop update manifest, and the GHCR image, so it is the
    highest-stakes push in the repo.

    This executes the shipped ``case`` block with synthetic ref lines rather than
    asserting on its text, so a refactor that keeps the strings but drops the
    behaviour still fails.
    """
    hook_path = repo_root / ".githooks" / "pre-push"
    hook_text = hook_path.read_text(encoding="utf-8")
    case_block = re.search(r"case \"\$remote_ref\" in.*?esac\n", hook_text, re.DOTALL)
    assert case_block, f"{hook_path.name} should still classify pushed refs in a case block."
    assert "refs/tags/v*" in case_block.group(0), (
        f"{hook_path.name} must gate release tags (`refs/tags/v*`), not only `refs/heads/main`; "
        "an ungated tag push publishes the release, the signed manifest, and the image."
    )

    shell = _bash_executable()
    if not shell:
        return

    script = (
        "need_gate=0\nbranch_ref=''\n"
        'for remote_ref in "$@"; do\n'
        + case_block.group(0)
        + "done\n"
        + 'echo "$need_gate|$branch_ref"\n'
    )

    def _detect(refs: list[str]) -> str:
        # Refs are passed as positional arguments rather than stdin: the WSL
        # launcher accepts `-c` but drops stdin, which would make every
        # assertion below pass for the wrong reason.
        completed = subprocess.run(
            [shell, "-c", script, "--", *refs],
            capture_output=True,
            text=True,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        return completed.stdout.strip()

    assert _detect(["refs/tags/v0.3.0"]) == "1|refs/tags/v0.3.0", "a release tag must be gated"
    assert _detect(["refs/heads/main"]) == "1|refs/heads/main", "main must stay gated"
    assert _detect(["refs/heads/feature/x"]) == "0|", "a feature branch must not be gated"
    assert _detect(["refs/tags/rollback-2026-09-25"]) == "0|", (
        "a rollback tag is not a release and must not be gated"
    )
    assert _detect(["refs/tags/v1.2.3", "refs/heads/main"]).startswith("1|"), (
        "a multi-ref push containing a release must be gated"
    )


def test_shell_hooks_have_no_backticks_in_case_branch_comments(repo_root: Path) -> None:
    """Reject backticks in comments inside a shell ``case`` branch.

    bash performs command substitution inside a ``case`` branch's comments, so a
    comment that quotes a command runs it. Verified on Git Bash 5.3: a comment
    reading ``git push origin vX.Y.Z`` inside a case branch issued a real push
    attempt against the live remote and left ``need_gate`` empty, silently
    disabling the gate it was documenting. The same backticks outside a case
    branch are inert (verified), so this only scans case blocks.
    """
    offenders: list[str] = []
    for hook_path in sorted((repo_root / ".githooks").glob("*")):
        if not hook_path.is_file():
            continue
        text = hook_path.read_text(encoding="utf-8")
        for block in re.finditer(r"case\s+.*?\n.*?\besac\n", text, re.DOTALL):
            start_line = text[: block.start()].count("\n") + 1
            for offset, line in enumerate(block.group(0).splitlines()):
                stripped = line.lstrip()
                if stripped.startswith("#") and "`" in stripped:
                    offenders.append(f"{hook_path.name}:{start_line + offset}")
    assert not offenders, (
        "Backticks in a comment inside a shell `case` branch are executed as command "
        "substitution by bash, which can silently disable a gate or run the quoted "
        f"command: {offenders}"
    )


def test_pre_commit_hook_runs_lint_gate() -> None:
    root = ROOT
    hook_path = root / ".githooks" / "pre-commit"
    hook_text = hook_path.read_text(encoding="utf-8")

    assert "npm run lint:precommit:changed" in hook_text, (
        f"{hook_path.name} should invoke the changed-file lint gate before every commit."
    )


def test_package_json_dev_pipeline_uses_module_entrypoint(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    assert package["scripts"]["dev:pipeline"] == (
        "npm run check:python-version && python -m src.jobs.pipeline --force-refresh-all"
    )


def test_package_json_packaged_smoke_scripts_use_direct_dist_by_default(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    scripts = package["scripts"]
    assert scripts["test:frontend:packaged"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py"
    )
    assert scripts["test:frontend:packaged:sync-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --sync-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:update-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --desktop-update-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:orphan-reclaim-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --orphan-reclaim-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:browser-job-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --browser-job-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:desktop-lifecycle-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --desktop-lifecycle-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:active-task-close-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --active-task-close-rehearsal --runtime-timeout 60"
    )
    assert scripts["test:frontend:packaged:task-abort-schedule-rehearsal"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --open-path admin.html --node-smoke-script tests/frontend/packaged-desktop-smoke.task-abort-schedule.mjs --runtime-timeout 60 --playwright-timeout 240"
    )
    assert scripts["test:frontend:packaged:first-run"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --open-path desktop-probe.html --node-smoke-script tests/frontend/packaged-desktop-smoke.first-run-jobs.mjs --runtime-timeout 60 --playwright-timeout 240"
    )
    assert scripts["test:frontend:packaged:jobs-feed-recovery"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --open-path desktop-probe.html --node-smoke-script tests/frontend/packaged-desktop-smoke.jobs-feed-recovery.mjs --runtime-timeout 60 --playwright-timeout 240"
    )
    assert scripts["test:frontend:packaged:jobs-pipeline"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --node-smoke-script tests/frontend/packaged-desktop-smoke.jobs-pipeline.mjs --playwright-timeout 300"
    )
    assert scripts["test:frontend:packaged:admin-active-run"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --open-path admin.html --node-smoke-script tests/frontend/packaged-desktop-smoke.admin-active-run.mjs --runtime-timeout 60 --playwright-timeout 180"
    )
    assert scripts["test:frontend:packaged:orchestrated"] == (
        "npm run check:python-version && python src/packaged_desktop_smoke.py --exe-path _out/latest/build/portable/Baluffo.exe"
    )


def test_package_json_perf_scripts_reuse_existing_perf_entrypoints(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    scripts = package["scripts"]
    assert scripts["perf:py:timing"] == "npm run test:py:timing"
    assert scripts["perf:discovery:benchmark"] == (
        "npm run check:python-version && python src/discovery_sanity_benchmark.py"
    )
    assert scripts["perf:startup:cold"] == "npm run probe:desktop:startup:cold"
    assert scripts["perf:startup:pair"] == "npm run probe:desktop:startup:pair"
    assert scripts["perf:startup:warm"] == "npm run probe:desktop:startup:warm"


def _workflow_triggers(workflow: object) -> dict[str, object]:
    """The trigger mapping of a parsed workflow (PyYAML reads `on` as True)."""
    assert isinstance(workflow, dict)
    triggers = workflow.get("on") or workflow.get(True) or {}
    assert isinstance(triggers, dict)
    return triggers


def test_release_publication_waits_for_every_channel(repo_root: Path) -> None:
    """A release must not publish before every channel has built.

    v0.3.071 went public at 2026-12-04T20:47:54Z with 3 of its 5 assets: the
    Windows files, but no AppImage and no Linux manifest. ``Build Container`` had
    failed at 20:33:47Z and ``build-linux`` at 20:35:26Z, yet the release went
    public because each channel workflow ended in its own
    ``softprops/action-gh-release`` step, so the channel that finished last
    published a release the other two never finished building. Publication now
    happens in one job that ``needs`` all three channels.
    """
    workflows = repo_root / ".github" / "workflows"
    release_path = workflows / "release.yml"
    assert release_path.is_file(), "release.yml must be the single release workflow."
    release = yaml.safe_load(release_path.read_text(encoding="utf-8"))
    jobs = release["jobs"]

    assert set(jobs["publish"]["needs"]) == {"windows", "linux", "container"}, (
        "release.yml's publish job must need every channel, so it cannot run "
        "before the AppImage and the Linux manifest exist."
    )
    for channel in ("windows", "linux", "container"):
        assert channel in jobs, f"release.yml is missing the {channel} job."
        assert "uses" in jobs[channel], f"the {channel} job must call its channel workflow."
        assert "secrets" in jobs[channel], f"the {channel} job must inherit its secrets."

    triggers = _workflow_triggers(release)
    assert set(triggers) == {"push", "workflow_dispatch"}, (
        "release.yml must run on a v* tag and on the manual recovery dispatch."
    )
    release_text = release_path.read_text(encoding="utf-8")
    assert "python scripts/extract_release_notes.py" in release_text, (
        "release.yml must extract the release notes from the changelog section."
    )
    publish = yaml.dump(jobs["publish"])
    assert "inputs.release_tag" in publish, (
        "the publish job must check out the recovered tag, so its notes describe "
        "the release being repaired."
    )

    dispatch = yaml.dump(triggers["workflow_dispatch"])
    assert "linux-only" in dispatch, (
        "release.yml's dispatch must offer a linux-only recovery that skips the "
        "Windows rebuild and the container image."
    )
    publish_if = str(jobs["publish"].get("if", ""))
    assert "always()" in publish_if, (
        "the publish job must still evaluate when a channel was skipped (a "
        "linux-only recovery), and its result checks are the real gate."
    )
    assert "needs.linux.result == 'success'" in publish_if, (
        "the publish job must fail closed on a failed Linux channel."
    )
    container_if = str(jobs["container"].get("if", ""))
    assert "inputs.channels" not in container_if, (
        "a recovery must never rebuild the container image under a published tag."
    )


def test_a_tag_publishes_only_through_the_release_workflow(repo_root: Path) -> None:
    """A v* tag must reach publication only through release.yml.

    Each channel workflow builds and uploads its own artifacts but must never
    create or update the release: two publishers race, and the channel that
    finishes first publishes a release whose other channels failed. It must also
    stay callable, because release.yml is the only thing that runs it for a tag.
    """
    workflows = repo_root / ".github" / "workflows"
    release_text = (workflows / "release.yml").read_text(encoding="utf-8")

    assert "gh release create" in release_text and "gh release upload" in release_text, (
        "release.yml must be the one place that creates the draft and uploads the release assets."
    )
    for channel_workflow in (
        "build-portable-exe.yml",
        "build-linux.yml",
        "build-container.yml",
    ):
        text = (workflows / channel_workflow).read_text(encoding="utf-8")
        for forbidden_publisher in (
            "softprops/action-gh-release",
            "gh release create",
            "gh release upload",
            "gh release edit",
        ):
            assert forbidden_publisher not in text, (
                f"{channel_workflow} must not create, upload or publish the release: "
                "release.yml owns publication, and a second publisher can leave a "
                "public release with only the channels that finished."
            )
        triggers = _workflow_triggers(yaml.safe_load(text))
        assert "workflow_call" in triggers, f"{channel_workflow} must be callable from release.yml."
        if channel_workflow != "build-container.yml":
            assert "python tools/pin_recovery_version.py" in text, (
                f"{channel_workflow} must pin the recovery's version, so its "
                "assets and release notes carry the version of the release they "
                "rebuild."
            )


def _release_asset_contract(repo_root: Path) -> tuple[str, ...]:
    """The five release assets, from the one contract every publisher reads."""
    path = repo_root / ".github" / "release-assets.json"
    return (
        *_channel_assets("windows", "0.0.0", path),
        *_channel_assets("linux", "0.0.0", path),
    )


def release_workflow(repo_root: Path) -> dict[str, Any]:
    workflow: dict[str, Any] = yaml.safe_load(
        (repo_root / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    )
    return workflow


def _release_publish_steps(repo_root: Path) -> list[dict[str, object]]:
    release = release_workflow(repo_root)
    steps = release["jobs"]["publish"]["steps"]
    assert isinstance(steps, list) and steps, "release.yml's publish job should declare steps."
    return steps


def _release_confirmation_script(repo_root: Path) -> str:
    """The confirmation script the publish job writes, extracted from the shipped YAML."""
    for step in _release_publish_steps(repo_root):
        script = str(step.get("run", ""))
        if "cat > dist/confirm_release_assets.py <<'PY'" not in script:
            continue
        match = re.search(
            r"cat > dist/confirm_release_assets\.py <<'PY'\n(.*?)\nPY(?:\n|$)",
            script,
            re.DOTALL,
        )
        assert match, "the confirmation script heredoc must end on a line containing only PY."
        return match.group(1)
    raise AssertionError("release.yml must write dist/confirm_release_assets.py.")


def test_release_publication_is_a_draft_until_every_asset_is_confirmed(repo_root: Path) -> None:
    """A failed upload must leave a draft, never a public release with 3 of 5 assets.

    v0.3.071 went public at 2026-12-04T20:47:54Z holding only the Windows files because
    publication was two direct uploads to an already-public release: the Windows step
    created it, and the Linux step failed after it was visible. The publish job now
    stages a draft, uploads every channel asset, confirms all five with their uploaded
    state and size, and only then undrafts.
    """
    steps = _release_publish_steps(repo_root)
    names = [str(step.get("name", "")) for step in steps]
    scripts = [str(step.get("run", "")) for step in steps]

    for step in steps:
        assert not str(step.get("uses", "")).startswith("softprops/action-gh-release"), (
            "release.yml must stage a draft release instead of uploading straight to an "
            "already-public release, where a later upload failure leaves it partial."
        )

    def step_index(name: str) -> int:
        for index, step_name in enumerate(names):
            if step_name == name:
                return index
        raise AssertionError(f"release.yml's publish job is missing the {name!r} step.")

    create = step_index("Stage the release as a draft")
    upload = step_index("Upload this run's assets to the staged release")
    confirm = step_index("Confirm the staged release holds every asset")
    undraft = step_index("Undraft the confirmed release")
    published = step_index("Confirm the published release holds every asset")
    assert "--draft" in scripts[confirm] and "--published" in scripts[published]
    assert create < upload < confirm < undraft < published, (
        "release.yml must create the draft, upload the assets, confirm all five, and only "
        "then undraft; the published confirmation must follow the undraft."
    )
    assert "steps.stage.outputs.draft == 'true'" in str(steps[undraft].get("if", "")), (
        "the undraft step must run only when the staged release is still a draft; a "
        "recovery of an already-published release must not try to undraft it."
    )
    concurrency = str(release_workflow(repo_root).get("concurrency", {}).get("group", ""))
    assert "release_tag" in concurrency and "github.ref_name" in concurrency, (
        "release.yml must key publication by the release tag through the dispatch "
        "input, so a tag push and a recovery dispatch for that tag serialize instead "
        "of staging one draft twice."
    )

    stage = scripts[create]
    assert "from tools.resolve_release_assets import channel_assets" in stage, (
        "the stage step must read the one release asset contract instead of a copy."
    )
    assert "baluffo-portable-" not in stage and "baluffo-ship-" not in stage, (
        "the stage step must not carry its own copy of the release asset names."
    )
    assert "upload-assets.txt" in stage and "expected-assets.txt" in stage
    assert "gh api --paginate" in stage and "select(.tag_name ==" in stage, (
        "the stage step must look up every release object at the tag, not only the one "
        "the tag endpoint happens to return."
    )
    assert "refusing to pick one" in stage, (
        "the stage step must fail closed when a duplicate draft and a published release "
        "share the tag."
    )
    assert '-f tag_name="$RELEASE_TAG"' in stage, (
        "the body PATCH must send the tag name: PATCHing a draft without tag_name detaches "
        "its tag to untagged-<hash>, which is what failed v0.3.076's rerun upload."
    )
    assert "resolves to" in stage, (
        "the stage step must re-check that the draft still answers to its tag: a detached "
        "draft no longer matches the tag lookup, so the next run would create a second one."
    )

    assert "gh release create" in stage and "--verify-tag" in stage, (
        "the stage step must create the draft with --verify-tag, so it never creates the "
        "release's tag from the default branch."
    )
    assert "--draft" in stage and "--draft=false" not in stage, (
        "the stage step must create the release as a draft, never publish it directly."
    )
    assert "python dist/confirm_release_assets.py --draft" in scripts[confirm], (
        "the pre-undraft confirmation must run the generated confirmation against the draft."
    )
    assert "python dist/confirm_release_assets.py --published" in scripts[published], (
        "the published confirmation must run the generated confirmation."
    )
    assert "--clobber" in scripts[upload], (
        "the upload step must pass --clobber, so a rerun replaces an asset a failed "
        "upload already attached instead of failing on it."
    )
    for index, step in enumerate(steps):
        assert not step.get("continue-on-error"), (
            f"release.yml's publish step {names[index]!r} must not continue on error: a "
            "failed confirmation would otherwise let the undraft run."
        )
    undrafts = [index for index, script in enumerate(scripts) if "draft=false" in script]
    assert undrafts == [undraft], (
        "release.yml must contain exactly one `draft=false`, on the undraft step, so no "
        "other step can publish the release."
    )

    confirmation = _release_confirmation_script(repo_root)
    assert 'asset.get("state") != "uploaded"' in confirmation, (
        "the confirmation must reject an asset that is not fully uploaded."
    )
    assert 'asset.get("size") != local.stat().st_size' in confirmation, (
        "the confirmation must reject an upload whose size disagrees with the local artifact."
    )
    assert "from tools.resolve_release_assets import asset_names" in confirmation, (
        "the confirmation must take the expected count from the shared contract."
    )
    verify = (repo_root / "tools" / "verify_release.py").read_text(encoding="utf-8")
    assert 'ROOT / ".github" / "release-assets.json"' in verify, (
        "tools/verify_release.py must read the shared release asset contract."
    )
    contract = json.loads(
        (repo_root / ".github" / "release-assets.json").read_text(encoding="utf-8")
    )
    assert set(contract) == {"windows", "linux"}, (
        "the release asset contract must declare the Windows and Linux channels."
    )
    assert len(contract["windows"]) == 3 and len(contract["linux"]) == 2, (
        "the contract must keep three Windows and two Linux release assets."
    )
    assert len(set(contract["windows"])) == 3 and len(set(contract["linux"])) == 2, (
        "the contract must keep three distinct Windows and two distinct Linux assets."
    )
    for channel_workflow, channel in (
        ("build-portable-exe.yml", "windows"),
        ("build-linux.yml", "linux"),
    ):
        text = (repo_root / ".github" / "workflows" / channel_workflow).read_text(encoding="utf-8")
        assert f"python tools/resolve_release_assets.py --channel {channel}" in text, (
            f"{channel_workflow} must resolve its release asset names through the shared "
            "resolver, which fails closed on a malformed contract."
        )
        assert "name: ${{ steps.release_assets.outputs." in text, (
            f"{channel_workflow} must name the artifacts it uploads from the resolver, "
            "not from a copied release asset name."
        )
        for literal in (
            "baluffo-portable-",
            "baluffo-ship-",
            "baluffo-desktop-update-manifest",
        ):
            assert literal not in text, (
                f"{channel_workflow} must not hardcode the release asset name {literal}."
            )
        copied = re.search(r"name:\s*[\"']?Baluffo-", text)
        assert copied is None, (
            f"{channel_workflow} must not hardcode the AppImage name: {copied.group(0)}"
        )


def test_release_asset_confirmation_rejects_a_partial_release(repo_root: Path) -> None:
    """Exercise the shipped confirmation: a full draft passes, a partial one fails."""
    script = _release_confirmation_script(repo_root)
    expected = [name.format(version="0.0.0") for name in _release_asset_contract(repo_root)]
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / ".github").mkdir()
        (root / "tools").mkdir()
        shutil.copy2(
            repo_root / "tools" / "resolve_release_assets.py",
            root / "tools" / "resolve_release_assets.py",
        )
        shutil.copy2(
            repo_root / ".github" / "release-assets.json",
            root / ".github" / "release-assets.json",
        )
        dist = root / "dist"
        dist.mkdir()
        (dist / "expected-assets.txt").write_text("\n".join(expected) + "\n", encoding="utf-8")
        (dist / "upload-assets.txt").write_text("\n".join(expected) + "\n", encoding="utf-8")
        (dist / "confirm_release_assets.py").write_text(script, encoding="utf-8")
        (dist / "release-version.txt").write_text("0.0.0\n", encoding="utf-8")
        for name in expected:
            (dist / name).write_bytes(b"asset")
        asset_rows = [{"name": name, "state": "uploaded", "size": 5} for name in expected]
        release = {"tag_name": "v0.0.0", "draft": True, "assets": asset_rows}

        def invoke(*args: str) -> subprocess.CompletedProcess[str]:
            (dist / "release.json").write_text(json.dumps(release), encoding="utf-8")
            return subprocess.run(
                [sys.executable, str(dist / "confirm_release_assets.py"), *args],
                cwd=root,
                capture_output=True,
                text=True,
                check=False,
            )

        complete = invoke("--draft")
        assert complete.returncode == 0, complete.stderr

        (dist / "expected-assets.txt").write_text("\n", encoding="utf-8")
        empty = invoke("--draft")
        assert empty.returncode == 1, empty.stderr
        assert "expected all 5" in empty.stderr

        contract = json.loads(
            (root / ".github" / "release-assets.json").read_text(encoding="utf-8")
        )
        contract["linux"] = contract["linux"][:1]
        (root / ".github" / "release-assets.json").write_text(
            json.dumps(contract), encoding="utf-8"
        )
        short_contract = invoke("--draft")
        assert short_contract.returncode == 1, short_contract.stderr
        assert "3 Windows and 2 Linux" in short_contract.stderr
        shutil.copy2(
            repo_root / ".github" / "release-assets.json",
            root / ".github" / "release-assets.json",
        )

        (dist / "expected-assets.txt").write_text("\n".join(expected) + "\n", encoding="utf-8")
        release["assets"] = asset_rows[:-1]
        missing = invoke("--draft")
        assert missing.returncode == 1, missing.stderr
        assert "not attached" in missing.stderr

        release["assets"] = [{"name": name, "state": "uploaded", "size": 5} for name in expected]
        (dist / expected[0]).write_bytes(b"asset-too-long")
        wrong_size = invoke("--draft")
        assert wrong_size.returncode == 1, wrong_size.stderr
        assert "bytes" in wrong_size.stderr

        (dist / expected[0]).write_bytes(b"asset")
        release["assets"] = [{"name": name, "state": "starter", "size": 5} for name in expected]
        starter = invoke("--draft")
        assert starter.returncode == 1, starter.stderr
        assert "starter" in starter.stderr

        release["assets"] = [{"name": name, "state": "uploaded", "size": 5} for name in expected]
        still_draft = invoke("--published")
        assert still_draft.returncode == 1, still_draft.stderr
        assert "still a draft" in still_draft.stderr

        release["draft"] = False
        published = invoke("--published")
        assert published.returncode == 0, published.stderr


_FAKE_GH = """\
import json
import os
import re
import sys
from pathlib import Path

state_path = Path(os.environ["FAKE_GH_STATE"])
state = json.loads(state_path.read_text(encoding="utf-8"))
tag = state["tag"]
fail_upload = os.environ.get("FAKE_GH_FAIL_UPLOAD", "")
drop_asset = os.environ.get("FAKE_GH_DROP_ASSET", "")
fail_list = os.environ.get("FAKE_GH_FAIL_LIST", "")
detach_on_patch = os.environ.get("FAKE_GH_DETACH_ON_PATCH", "")


def save() -> None:
    state_path.write_text(json.dumps(state), encoding="utf-8")


def release() -> dict[str, object] | None:
    # The workflow addresses the release by tag, so this lookup does too: a
    # detached draft stops answering to it here, as it does to GitHub's
    # tag-addressed upload. GitHub would still serve that release by ID; no
    # scenario fetches one that way.
    for candidate in state["releases"].values():
        if candidate.get("tag") == tag:
            return candidate
    return None


def fail(message: str) -> None:
    print(f"fake gh: {message}", file=sys.stderr)
    raise SystemExit(1)


def parse(arguments: list[str]) -> tuple[str, str | None, dict[str, str]]:
    method, url, fields = "GET", None, {}
    index = 0

    while index < len(arguments):
        argument = arguments[index]
        if argument == "-X":
            method = arguments[index + 1]
            index += 2
        elif argument in ("-F", "--field", "-f", "--raw-field"):
            key, value = arguments[index + 1].split("=", 1)
            fields[key] = value
            index += 2
        else:
            url = url or argument
            index += 1
    return method, url, fields


command = sys.argv[1:]
if command[:2] == ["release", "create"]:
    if release() is not None:
        fail(f"release {tag} already exists")
    state["releases"][tag] = {
        "id": state["next_id"],
        "tag": tag,
        "draft": True,
        "body": "",
        "assets": [],
        "undrafted": 0,
    }
    state["next_id"] += 1
    save()
    raise SystemExit(0)

if command[:2] == ["release", "upload"]:
    found = release()
    if found is None or command[2:3] != [tag]:
        fail("upload target is missing")
    clobber = "--clobber" in command
    for file in command[3:]:
        if file == "--clobber":
            continue
        name = Path(file).name
        if name == fail_upload:
            fail(f"upload failed for {name}")
        if name == drop_asset:
            continue
        if not clobber and any(asset["name"] == name for asset in found["assets"]):
            fail(f"{name} already exists; pass --clobber to replace it")
        found["assets"] = [asset for asset in found["assets"] if asset["name"] != name]
        found["assets"].append(
            {"name": name, "state": "uploaded", "size": Path(file).stat().st_size}
        )
    save()
    raise SystemExit(0)

if command[:1] != ["api"]:
    fail(f"unsupported command {' '.join(command)}")

method, url, fields = parse(command[1:])
if "--paginate" in command:
    if fail_list:
        fail("cannot list releases")
    found = release()
    if found is not None and state.get("list_misses", 0) > 0:
        # GitHub can serve a just-created draft only on a later listing.
        state["list_misses"] -= 1
        save()
        found = None
    if "--slurp" in command:
        # The decide step lists every release, not one tag, and `gh --slurp`
        # returns one JSON array per page.
        rows = []
        if found is not None:
            rows.append(
                {
                    "id": found["id"],
                    "tag_name": found["tag"],
                    "draft": found["draft"],
                    "assets": found["assets"],
                }
            )
        print(json.dumps([rows]))
        raise SystemExit(0)
    expression = command[command.index("--jq") + 1]
    wanted = re.search(r'tag_name == "([^"]+)"', expression).group(1)
    if found is not None and wanted == tag:
        print(f"{found['id']}\\t{'true' if found['draft'] else 'false'}")
    raise SystemExit(0)

match = re.search(r"/releases/(\\d+)$", url or "")
if match is None:
    fail(f"unsupported URL {url}")
found = release()
if found is None or found["id"] != int(match.group(1)):
    fail(f"no release at {url}")

if method == "PATCH":
    for key, value in fields.items():
        if key == "body":
            found["body"] = Path(value.removeprefix("@")).read_text(encoding="utf-8")
        elif key == "tag_name":
            found["tag"] = value
        elif key == "draft":
            found["draft"] = value == "true"
            found["undrafted"] += value == "false"
        else:
            fail(f"unsupported field {key}")
    if found["draft"] and (detach_on_patch or "tag_name" not in fields):
        # GitHub detaches a draft's tag when a PATCH omits tag_name, which is what
        # made v0.3.076's rerun upload fail with "release not found".
        found["tag"] = "untagged-deadbeef"
    save()
    raise SystemExit(0)

print(json.dumps(found))
"""


def test_release_publish_sequence_undrafts_only_after_confirmation(repo_root: Path) -> None:
    """Run the shipped publish steps against a stub gh, so their order is exercised.

    The confirmation script is tested directly, but a run that undrafted before the
    confirmation, or that created a public release, would still pass that test. The
    stub implements only the calls release.yml makes and records the release object
    every step produces.
    """
    shell = _bash_executable()
    if not shell:
        return

    steps = _release_publish_steps(repo_root)
    step_by_name = {str(step.get("name", "")): step for step in steps}
    expected = [name.format(version="0.0.0") for name in _release_asset_contract(repo_root)]
    tag = "v0.0.0"

    def prepare(root: Path) -> dict[str, Any]:
        (root / ".github").mkdir()
        (root / "tools").mkdir()
        shutil.copy2(
            repo_root / "tools" / "resolve_release_assets.py",
            root / "tools" / "resolve_release_assets.py",
        )
        shutil.copy2(
            repo_root / ".github" / "release-assets.json",
            root / ".github" / "release-assets.json",
        )
        shutil.copy2(
            repo_root / "tools" / "release_publish_plan.py",
            root / "tools" / "release_publish_plan.py",
        )
        (root / "dist").mkdir()
        for name in expected:
            (root / "dist" / name).write_bytes(b"asset")
        (root / "release-notes.md").write_text("notes\n", encoding="utf-8")
        (root / "fake_gh.py").write_text(_FAKE_GH, encoding="utf-8")
        state: dict[str, Any] = {"tag": tag, "next_id": 101, "releases": {}}
        (root / "fake-state.json").write_text(json.dumps(state), encoding="utf-8")
        return state

    def template(text: str, release_id: str) -> str:
        return (
            text.replace("${{ steps.release.outputs.tag }}", tag)
            .replace("${{ steps.release.outputs.version }}", "0.0.0")
            .replace("${{ needs.windows.result }}", "success")
            .replace("${{ needs.linux.result }}", "success")
            .replace(
                "${{ steps.stage.outputs.release_id || steps.plan.outputs.release_id }}",
                release_id,
            )
            .replace("${{ steps.stage.outputs.release_id }}", release_id)
        )

    def environment(**knobs: str) -> dict[str, str]:
        return {
            **os.environ,
            **knobs,
            "GITHUB_REPOSITORY": "owner/repo",
            "RELEASE_TAG": tag,
            "RELEASE_VERSION": "0.0.0",
            "FAKE_GH_STATE": "fake-state.json",
            "GITHUB_OUTPUT": "stage-output.txt",
        }

    def run(
        root: Path, variables: dict[str, str], name: str, release_id: str = ""
    ) -> subprocess.CompletedProcess[str]:
        step = step_by_name[name]
        script = template(str(step.get("run", "")), release_id)
        env = step.get("env")
        step_env = (
            {str(key): template(str(value), release_id) for key, value in env.items()}
            if isinstance(env, dict)
            else {}
        )
        (root / "step.sh").write_text(script, encoding="utf-8")
        return subprocess.run(
            [
                shell,
                "-c",
                # `sleep` is a no-op: the poll's wall clock is not what these steps
                # assert, only the reads it makes.
                'gh() { python ./fake_gh.py "$@"; }; sleep() { :; }; source ./step.sh',
            ],
            cwd=root,
            env={**variables, **step_env},
            capture_output=True,
            text=True,
            # An unbounded poll must fail this gate, not hang it.
            timeout=300,
            check=False,
        )

    def outputs(root: Path) -> dict[str, str]:
        return dict(
            line.split("=", 1)
            for line in (root / "stage-output.txt").read_text(encoding="utf-8").splitlines()
            if "=" in line
        )

    def staged(root: Path) -> dict[str, Any]:
        state: dict[str, Any] = json.loads((root / "fake-state.json").read_text(encoding="utf-8"))
        release: dict[str, Any] = state["releases"][tag]
        return release

    def prepare_missing(root: Path, misses: int) -> dict[str, str]:
        """Prepare a root whose first `misses` release listings come back empty."""
        state = prepare(root)
        state["list_misses"] = misses
        (root / "fake-state.json").write_text(json.dumps(state), encoding="utf-8")
        return environment()

    def stage_step(root: Path, variables: dict[str, str]) -> subprocess.CompletedProcess[str]:
        """Write the confirmation script and run the staging step, without asserting."""
        prepared = run(root, variables, "Prepare the release asset confirmation")
        assert prepared.returncode == 0, prepared.stderr
        return run(root, variables, "Stage the release as a draft")

    def decide(root: Path, variables: dict[str, str]) -> dict[str, str]:
        """Run the read-only decide step and return the outputs it derived."""
        planned = run(root, variables, "Decide whether this run may publish")
        assert planned.returncode == 0, planned.stderr
        return outputs(root)

    def staged_outputs(root: Path, variables: dict[str, str]) -> dict[str, str]:
        stage = stage_step(root, variables)
        assert stage.returncode == 0, stage.stderr
        return outputs(root)

    def publish(
        root: Path, variables: dict[str, str], release_id: str, *, undraft: bool = True
    ) -> None:
        """Run the steps after staging and assert the release ends up public."""
        variables = {**variables, "GITHUB_OUTPUT": "unused-output.txt"}
        upload = run(root, variables, "Upload this run's assets to the staged release", release_id)
        assert upload.returncode == 0, upload.stderr
        confirm = run(root, variables, "Confirm the staged release holds every asset", release_id)
        assert confirm.returncode == 0, confirm.stderr
        assert staged(root)["undrafted"] == 0, (
            "the upload and the confirmation must not publish the release"
        )
        if undraft:
            assert staged(root)["draft"] is True, "the undraft step must start from a draft"
            step = run(root, variables, "Undraft the confirmed release", release_id)
            assert step.returncode == 0, step.stderr
        published = run(
            root, variables, "Confirm the published release holds every asset", release_id
        )
        assert published.returncode == 0, published.stderr
        release = staged(root)
        assert release["draft"] is False
        expected_undrafts = 1 if undraft else 0
        assert release["undrafted"] == expected_undrafts
        assert sorted(str(asset["name"]) for asset in release["assets"]) == sorted(expected)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        prepare(root)
        variables = environment()
        assert staged_outputs(root, variables) == {"release_id": "101", "draft": "true"}
        staged_release = staged(root)
        assert staged_release["tag"] == tag, (
            "the stage step's body PATCH must send the draft's tag name: a body-only "
            "PATCH detached it in v0.3.076, and every later tag lookup then missed."
        )
        assert staged_release["body"] == "notes\n"
        publish(root, variables, "101")

    with tempfile.TemporaryDirectory() as tmp:
        # v0.3.076's first half: the read right after the create came back empty for
        # a draft that existed, the run listed once, saw nothing and gave up. The
        # first two listings here miss, covering that empty first listing and the
        # read after it; the poll must resolve the ID and the run publish.
        root = Path(tmp)
        variables = prepare_missing(root, 2)
        assert staged_outputs(root, variables) == {"release_id": "101", "draft": "true"}
        publish(root, variables, "101")

    with tempfile.TemporaryDirectory() as tmp:
        # The poll is bounded: a draft the API never lists must fail the stage rather
        # than wait forever or let the run continue without the ID it addresses.
        root = Path(tmp)
        variables = prepare_missing(root, 9)
        stage = stage_step(root, variables)
        assert stage.returncode != 0, "an unlistable draft must fail the stage"
        assert "cannot find it back" in stage.stderr
        state = json.loads((root / "fake-state.json").read_text(encoding="utf-8"))
        assert state["list_misses"] == 4, "the stage must look five times, then fail"
        release = staged(root)
        assert release["draft"] is True
        assert release["undrafted"] == 0
        assert release["assets"] == []

    with tempfile.TemporaryDirectory() as tmp:
        # The stage step must fail closed if a PATCH ever detaches the tag anyway: a
        # detached draft no longer matches the tag lookup, so the next run would
        # create a second draft at the same tag and the upload would miss the release.
        root = Path(tmp)
        prepare(root)
        variables = environment(FAKE_GH_DETACH_ON_PATCH="1")
        stage = stage_step(root, variables)
        assert stage.returncode != 0, "a detached tag must fail the stage"
        assert "resolves to 0 releases" in stage.stderr
        release = staged(root)
        assert release["undrafted"] == 0

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        prepare(root)
        variables = environment(FAKE_GH_FAIL_UPLOAD=expected[-1])
        staged_outputs(root, variables)
        variables["GITHUB_OUTPUT"] = "unused-output.txt"
        upload = run(root, variables, "Upload this run's assets to the staged release", "101")
        assert upload.returncode != 0
        release = staged(root)
        assert release["draft"] is True, "a failed upload must not publish a partial release"
        assert release["undrafted"] == 0
        assert len(release["assets"]) < len(expected)

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        prepare(root)
        variables = environment(FAKE_GH_DROP_ASSET=expected[2])
        release_id = staged_outputs(root, variables)["release_id"]
        variables["GITHUB_OUTPUT"] = "unused-output.txt"
        upload = run(root, variables, "Upload this run's assets to the staged release", release_id)
        assert upload.returncode == 0, upload.stderr
        confirm = run(root, variables, "Confirm the staged release holds every asset", release_id)
        assert confirm.returncode != 0, "a missing asset must fail the confirmation"
        release = staged(root)
        assert release["draft"] is True
        assert release["undrafted"] == 0

    with tempfile.TemporaryDirectory() as tmp:
        # The v0.3.077 rerun: a channel rerun re-ran publish against a release
        # that was already public with all five assets, and the old job replaced
        # every byte. The decide step must make it a no-op that still confirms 5/5.
        root = Path(tmp)
        state = prepare(root)
        state["releases"][tag] = {
            "id": 101,
            "tag": tag,
            "draft": False,
            "body": "published body\n",
            "assets": [{"name": name, "state": "uploaded", "size": 5} for name in expected],
            "undrafted": 0,
        }
        (root / "fake-state.json").write_text(json.dumps(state), encoding="utf-8")
        variables = environment()
        planned = decide(root, variables)
        assert planned["mode"] == "skip"
        assert planned["release_id"] == "101"
        release = staged(root)
        assert release["undrafted"] == 0, "a skip must not undraft a published release"
        assert release["body"] == "published body\n", "a skip must not PATCH the body"
        assert len(release["assets"]) == len(expected)
        prepared = run(root, variables, "Prepare the release asset confirmation")
        assert prepared.returncode == 0, prepared.stderr
        variables["GITHUB_OUTPUT"] = "unused-output.txt"
        published = run(root, variables, "Confirm the published release holds every asset", "101")
        assert published.returncode == 0, published.stderr

    with tempfile.TemporaryDirectory() as tmp:
        # A public release missing an asset is not repaired silently: its bytes
        # are already published, so the fix belongs to a new patch version.
        root = Path(tmp)
        state = prepare(root)
        state["releases"][tag] = {
            "id": 101,
            "tag": tag,
            "draft": False,
            "body": "",
            "assets": [{"name": name, "state": "uploaded", "size": 5} for name in expected[:-1]],
            "undrafted": 0,
        }
        (root / "fake-state.json").write_text(json.dumps(state), encoding="utf-8")
        variables = environment()
        refusal = run(root, variables, "Decide whether this run may publish")
        assert refusal.returncode != 0, (
            "a public release missing an asset must fail the publish plan"
        )
        assert "never repaired silently" in refusal.stderr
        release = staged(root)
        assert release["undrafted"] == 0
        assert len(release["assets"]) == len(expected) - 1

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        prepare(root)
        variables = environment(FAKE_GH_FAIL_LIST="1")
        stage = stage_step(root, variables)
        assert stage.returncode != 0, "a failed release lookup must fail the stage"
        state: dict[str, Any] = json.loads((root / "fake-state.json").read_text(encoding="utf-8"))
        assert tag not in state["releases"], "a failed lookup must not create a release"

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        prepare(root)
        variables = environment()
        contract = json.loads(
            (root / ".github" / "release-assets.json").read_text(encoding="utf-8")
        )
        contract["linux"] = contract["linux"][:1]
        (root / ".github" / "release-assets.json").write_text(
            json.dumps(contract), encoding="utf-8"
        )
        stage = stage_step(root, variables)
        assert stage.returncode != 0, "a short contract must fail the stage"
        state: dict[str, Any] = json.loads((root / "fake-state.json").read_text(encoding="utf-8"))
        assert tag not in state["releases"], "a short contract must not create a release"


def _workflow_jobs(repo_root: Path, workflow_name: str) -> dict[str, Any]:
    """Parsed jobs of one workflow."""
    path = repo_root / ".github" / "workflows" / workflow_name
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    jobs = payload.get("jobs") if isinstance(payload, dict) else None
    assert isinstance(jobs, dict) and jobs, f"{workflow_name} should declare jobs."
    return jobs


def _named_step(jobs: dict[str, Any], job_id: str, step_name: str) -> dict[str, Any]:
    """One named step of a job."""
    steps = jobs[job_id]["steps"]
    for step in steps:
        if step.get("name") == step_name:
            return step
    raise AssertionError(f"{job_id} should declare a {step_name!r} step.")


def test_build_linux_smoke_step_cannot_hold_the_job_open(repo_root: Path) -> None:
    """The AppImage smoke must end even when a process escapes the runner's kill.

    Run 48172443145 attempt 1 started ``Smoke test AppImage`` at 22:17:40Z and
    never concluded it; the job was cancelled by hand 30 minutes later. The tag
    carried ``timeout-minutes: 10``, so the limit fired but did not end the step:
    the app starts under ``setsid``, in its own session, and its stdout/stderr
    stayed on the step's pipe, so one surviving process held the log open. The
    script also ended cleanup with a bare ``wait "$APP_PID"``, the one wait in it
    with no deadline.
    """
    jobs = _workflow_jobs(repo_root, "build-linux.yml")
    job = jobs["linux-appimage"]
    assert job.get("timeout-minutes"), (
        "the linux-appimage job must cap its wall time as a backstop."
    )
    step = _named_step(jobs, "linux-appimage", "Smoke test AppImage")
    assert step.get("timeout-minutes"), "the smoke step must keep its own bound."
    assert step.get("id") == "smoke", (
        "the smoke step needs an id so the failure upload can read its outcome."
    )
    run = str(step.get("run", ""))
    assert "timeout --signal=TERM --kill-after=" in run, (
        "the smoke step must run the script under `timeout`, so an unbounded path "
        "ends the step from the outside."
    )
    assert "bash tools/smoke_test_appimage.sh" in run
    assert "APP_LOG" in (step.get("env") or {}), (
        "the smoke step must route the app's output to a log file, not the step log."
    )

    upload = _named_step(
        jobs, "linux-appimage", "Upload the AppImage smoke log when the smoke fails"
    )
    condition = str(upload.get("if", ""))
    assert "always()" in condition and "steps.smoke.outcome != 'success'" in condition, (
        "the smoke log upload must be reachable on a cancelled step (failure() is "
        "false then) and skipped on a green one."
    )
    assert ".tmp/appimage-smoke" in str((upload.get("with") or {}).get("path", "")), (
        "the upload must carry the app log directory the script writes."
    )

    script = (repo_root / "tools" / "smoke_test_appimage.sh").read_text(encoding="utf-8")
    assert '>"$APP_LOG" 2>&1 < /dev/null &' in script, (
        "the app must start with its output and stdin detached from the step."
    )
    assert script.count('wait "$APP_PID"') == 1, (
        "the app must be waited for in exactly one place, the bounded reap helper."
    )
    assert 'while kill -0 "$APP_PID" 2>/dev/null && ! app_is_zombie' in script, (
        "the one wait on the app pid must follow a deadline poll."
    )
    assert "trap 'cleanup; exit 143' INT TERM" in script, (
        "a cancelled step must run the bounded cleanup, not die mid-teardown."
    )
    assert 'tail -n 100 "$APP_LOG"' in script, (
        "a failure must print the app log, so the next hang explains itself."
    )


def test_release_publish_refuses_to_rewrite_a_published_release(repo_root: Path) -> None:
    """A channel rerun re-runs publish; it must be a no-op on a public release.

    GitHub documents that re-running a job also re-runs the jobs that depend on
    it. The v0.3.077 Linux rerun therefore re-ran ``publish``, which uploaded all
    five assets with ``--clobber``, PATCHed the body and undrafted without asking
    whether the release was already public. The old bytes are gone.

    The guard is structural: the decision is read from the release objects before
    any write, and every writing step is gated by it.
    """
    jobs = _workflow_jobs(repo_root, "release.yml")
    steps = jobs["publish"]["steps"]
    names = [str(step.get("name", "")) for step in steps]
    by_name = {str(step.get("name", "")): step for step in steps}

    # A recovery dispatch checks out the old tag, which predates this guard. The
    # overlay is what makes the decision possible there at all, so it is part of
    # the guard and not an implementation detail.
    overlay = by_name["Materialise the publish guard from the workflow ref"]
    overlay_run = str(overlay.get("run", ""))
    assert "github.ref" in str(overlay.get("env", {})), (
        "the overlay must read the workflow ref, not the tag it checked out."
    )
    for path in (
        "tools/release_publish_plan.py",
        "tools/resolve_release_assets.py",
        ".github/release-assets.json",
    ):
        assert path in overlay_run, (
            f"the overlay must materialise {path}; an older tag does not contain it."
        )
    assert 'git show "FETCH_HEAD:' in overlay_run

    decide = by_name["Decide whether this run may publish"]
    assert decide.get("id") == "plan", (
        "the decide step needs an id so the writing steps can read its mode."
    )
    decide_run = str(decide.get("run", ""))
    assert "tools/release_publish_plan.py" in decide_run, (
        "the decide step must use the tested decision tool, not inline shell logic."
    )
    assert "gh api --paginate" in decide_run and "--slurp" in decide_run, (
        "the decide step must read every page of the release listing."
    )
    assert "$GITHUB_OUTPUT" in decide_run, "the decide step must publish its mode."

    gate = "steps.plan.outputs.mode != 'skip'"
    gated = (
        "Stage the release as a draft",
        "Upload this run's assets to the staged release",
        "Confirm the staged release holds every asset",
        "Undraft the confirmed release",
    )
    for step_name in gated:
        assert gate in str(by_name[step_name].get("if", "")), (
            f"{step_name!r} must not run when the release is already public."
        )

    published = by_name["Confirm the published release holds every asset"]
    assert not published.get("if"), (
        "the published confirmation must still run on a skip, or the run prints no 5/5 evidence."
    )
    published_env = published.get("env") or {}
    assert "steps.plan.outputs.release_id" in str(published_env.get("RELEASE_ID", "")), (
        "a skip has no stage outputs, so the confirmation must read the plan's id."
    )

    assert names.index("Materialise the publish guard from the workflow ref") < names.index(
        "Decide whether this run may publish"
    ), "the guard must be materialised before it can decide."
    assert names.index("Decide whether this run may publish") < names.index(
        "Stage the release as a draft"
    ), "the decision must come before the first write."
    upload_run = str(by_name["Upload this run's assets to the staged release"].get("run", ""))
    assert "--clobber" in upload_run, (
        "a draft rerun must still replace an asset a failed upload attached."
    )
    for step in steps:
        if step is by_name["Upload this run's assets to the staged release"]:
            continue
        assert "--clobber" not in str(step.get("run", "")), (
            "--clobber belongs to the gated draft upload only; no other step may "
            "replace a published asset."
        )

    tool = (repo_root / "tools" / "release_publish_plan.py").read_text(encoding="utf-8")
    assert "never repaired silently" in tool, (
        "the plan tool must fail an incomplete public release instead of repairing it."
    )
    assert '"skip"' in tool and '"create"' in tool and '"stage"' in tool


_TIME_LIMITED_WORKFLOWS = (
    "release.yml",
    "build-linux.yml",
    "build-portable-exe.yml",
    "build-container.yml",
    "test.yml",
    "lint.yml",
)


def test_release_and_required_ci_jobs_cap_their_wall_time(repo_root: Path) -> None:
    """A job must fail at its own bound, not wait for a hand cancel.

    Run 48172443145 needed a manual cancel after 30 minutes, and that cancel is
    what let the rerun rewrite the release. A job-level cap is the last backstop
    above the per-step bounds.
    """
    for workflow_name in _TIME_LIMITED_WORKFLOWS:
        for job_id, job in _workflow_jobs(repo_root, workflow_name).items():
            if "uses" in job:
                # `timeout-minutes` is not allowed on a reusable-workflow call;
                # the cap belongs in the called workflow.
                continue
            assert isinstance(job.get("steps"), list) and job["steps"], (
                f"{workflow_name}:{job_id} should declare steps or call a workflow."
            )
            assert job.get("timeout-minutes"), (
                f"{workflow_name}:{job_id} runs steps but sets no timeout-minutes, "
                "so a hang can only end with a manual cancel."
            )


def test_container_image_installs_the_playwright_driver_runtime(repo_root: Path) -> None:
    """The image must install the library Playwright's bundled driver links.

    The driver shipped with Playwright 1.65.3 links ``libatomic.so.1``, and
    ``python -m playwright install --with-deps chromium`` runs that driver
    before it can install its own dependencies. Without the library the layer
    exits 127 and no image is built, so ``Build Container`` failed on every run
    from the 2026-12-03 dependency bump until v0.3.071 shipped without one.
    """
    dockerfile = (repo_root / "Dockerfile").read_text(encoding="utf-8")

    assert "libatomic1" in dockerfile, (
        "the Dockerfile must install libatomic1: Playwright's bundled Node "
        "driver links libatomic.so.1 before --with-deps can install anything."
    )
    assert dockerfile.index("libatomic1") < dockerfile.index("python -m playwright install"), (
        "libatomic1 must be installed on an earlier line than "
        "`python -m playwright install`, because the driver needs it to start."
    )
