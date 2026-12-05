from __future__ import annotations

import argparse
import ast
import fnmatch
import importlib
import inspect
import json
import re
import subprocess
import sys
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
TOOLS_ROOT = Path(__file__).resolve().parent
BASELINE_PATH = TOOLS_ROOT / "test_line_budget_baseline.json"
DEFERRED_SOURCE_BUDGET_PATH = TOOLS_ROOT / "deferred_source_line_budget.json"
FRONTEND_GUARDRAILS = TOOLS_ROOT / "frontend_structure_guardrails.mjs"
FIXTURE_REFERENCE_ALLOWLIST_PATH = TOOLS_ROOT / "fixture_reference_allowlist.json"
SOURCE_SUPPRESSION_BUDGET_PATH = TOOLS_ROOT / "source_suppression_budget.json"
BRIDGE_API_COMPOSITION_MODULES = {
    "src/bridge/admin_entrypoint_api.py",
    "src/bridge/api.py",
    "src/bridge/bootstrap.py",
}

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(TOOLS_ROOT) not in sys.path:
    sys.path.insert(0, str(TOOLS_ROOT))

from bridge_api_field_inventory import check_bridge_api_field_inventory
from bridge_route_inventory import check_bridge_route_inventory
from container_version_policy import (
    check_container_shipped_code_version_gate,
    check_pending_shipped_code_version_gate,
)
from dead_branch_policy import (
    check_dead_branch_stale_baseline,
    check_dead_branches,
)
from desktop_update_facade_inventory import check_desktop_update_facade_inventory
from desktop_update_root_dependency_inventory import (
    check_desktop_update_root_dependency_inventory,
)
from desktop_updater_root_dependency_inventory import (
    check_desktop_updater_root_dependency_inventory,
)
from duplicate_body_policy import (
    check_duplicate_bodies_stale_baseline,
    check_duplicate_function_bodies,
    collect_duplicate_patterns,
)
from eol_contract_policy import check_root_eol_contract, check_worktree_eol_contract
from loc_budget import check_loc_budget
from release_artifacts_policy import (
    check_build_linux_update_rehearsal_uses_the_contract,
    check_desktop_update_manifest_version,
    check_portable_zip_embedded_version,
    check_release_asset_producers_use_the_contract,
    check_runtime_manifest_names_match_the_contract,
    check_ship_bundle_embedded_version,
)
from source_registry_duplicate_url_policy import (
    check_active_seed_definitions,
    check_active_seed_duplicate_ids,
    check_active_seed_no_inline_asset_urls,
    check_active_seed_no_malformed_page_refs,
    check_active_seed_rows_are_registrations,
    check_active_seed_stale_baseline,
    check_active_seed_twin_career_urls,
)
from task_run_owner_policy import check_task_run_start_owner_fields
from timing_assertion_policy import (
    check_timing_assertion_stale_baseline,
    check_timing_assertions,
    collect_findings,
)
from update_manager_facade_inventory import check_update_manager_facade_inventory
from update_manager_runtime_facade_inventory import (
    check_update_manager_runtime_facade_inventory,
)
from workflow_syntax_policy import check_workflow_syntax

from scripts.ship_bundle_manifest import (
    APP_RUNTIME_SCRIPTS as SHIP_BUNDLE_APP_RUNTIME_SCRIPTS,
)
from scripts.ship_bundle_manifest import (
    NON_SHIPPING_TOP_LEVEL_MODULES as SHIP_BUNDLE_NON_SHIPPING_MODULES,
)

GROUPS = (
    "docs",
    "workflow",
    "compat",
    "routes",
    "frontend",
    "repo-root",
    "test-shape",
    "timing",
    "fixtures",
    "line-budget",
    "loc",
    "eol",
    "release",
    "registry",
    "bundle",
    "duplication",
    "dead-code",
)

# Duplicate-body gate mode. False = report new duplicate patterns as a warning
# but still exit 0; True = fail the run. Enforcing since the seeded baseline was
# validated: the int-coercion consolidation pruned 4 patterns, leaving 6 known
# groups, and the baseline holds exactly those.
DUP_GATE_ENFORCING = True

# Which container shipped-code version check this run performs (see
# run_release_group). Commit hooks pass --pending-container-version-gate so the
# staged commit is judged against the released version before it exists; pre-push
# and CI leave it False and check the whole post-bump window.
_PENDING_CONTAINER_VERSION_GATE = False

MARKDOWN_LINK_RE = re.compile(r"(?<!\!)\[[^\]]+\]\(([^)]+)\)")


# Documented fetcher defaults are claims about code, and the two drift quietly: a flag's
# default changes while the runtime-contract page keeps advertising the old number. Each
# entry names the one sentence that states a default and the literal that owns it, so the
# docs group fails when either side changes alone. A pattern that stops matching fails too --
# deleting the sentence that advertises a default is how it stops being checked. The owning
# literal is either a module-level constant or an argparse ``default=`` value.
@dataclass(frozen=True)
class DocumentedFetcherDefault:
    doc_path: str
    label: str
    pattern: str
    constant_path: str = ""
    constant_name: str = ""
    argparse_path: str = ""
    argparse_flag: str = ""


DOCUMENTED_FETCHER_DEFAULTS: tuple[DocumentedFetcherDefault, ...] = (
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--max-workers",
        r"`--max-workers` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_FETCH_MAX_WORKERS",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--max-per-domain",
        r"`--max-per-domain` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_FETCH_MAX_PER_DOMAIN",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "static per-host gate",
        r"separate fixed gate of `(\d+)` per host",
        "src/jobs/common/config.py",
        "DEFAULT_STATIC_FETCH_MAX_PER_DOMAIN",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--fetch-strategy",
        r"`--fetch-strategy` \(default `([^`]+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_FETCH_STRATEGY",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--adapter-http-concurrency",
        r"`--adapter-http-concurrency` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_ADAPTER_HTTP_CONCURRENCY",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--static-detail-concurrency",
        r"`--static-detail-concurrency` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_STATIC_DETAIL_CONCURRENCY",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--source-ttl-minutes",
        r"`--source-ttl-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_SOURCE_TTL_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--circuit-breaker-failures",
        r"`--circuit-breaker-failures` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_CIRCUIT_BREAKER_FAILURES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--circuit-breaker-zero-kept",
        r"`--circuit-breaker-zero-kept` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_CIRCUIT_BREAKER_ZERO_KEPT",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--circuit-breaker-cooldown-minutes",
        r"`--circuit-breaker-cooldown-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_CIRCUIT_BREAKER_COOLDOWN_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--browser-fallback-cooldown-minutes",
        r"`--browser-fallback-cooldown-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--hot-source-cadence-minutes",
        r"`--hot-source-cadence-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_HOT_SOURCE_CADENCE_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--cold-source-cadence-minutes",
        r"`--cold-source-cadence-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_COLD_SOURCE_CADENCE_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "--social-lookback-minutes",
        r"`--social-lookback-minutes` \(default `(\d+)`\)",
        "src/jobs/common/config.py",
        "DEFAULT_SOCIAL_LOOKBACK_MINUTES",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "static_source_time_budget_s",
        r"`static_source_time_budget_s`, (\d+) s by default",
        "src/jobs/adapters/static_runtime_support.py",
        "STATIC_SOURCE_TIME_BUDGET_DEFAULT_S",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "static_failure_budget_s",
        r"`static_failure_budget_s`, (\d+) s by default",
        "src/jobs/adapters/static_runtime_support.py",
        "STATIC_FAILURE_BUDGET_DEFAULT_S",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "ordinary redirect chain",
        r"ordinary chain is capped at (four|[\d,]+) HTTP requests",
        "src/jobs/adapters/static_runtime_support.py",
        "_MAX_STATIC_REDIRECT_HOPS",
    ),
    DocumentedFetcherDefault(
        "docs/fetcher-runtime-contracts.md",
        "cookie-jar retry lane",
        r"cookie-jar retry lane is separate and capped at (six|[\d,]+) attempts",
        "src/jobs/adapters/static_cookie_retry.py",
        "COOKIE_RETRY_MAX_HOPS",
    ),
    DocumentedFetcherDefault(
        "docs/scraping-pipeline.md",
        "static redirect hops",
        r"at most (four|[\d,]+) HTTP requests",
        "src/jobs/adapters/static_runtime_support.py",
        "_MAX_STATIC_REDIRECT_HOPS",
    ),
)

_NUMBER_WORDS = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
    "ten": 10,
}


@dataclass(frozen=True)
class GuardFailure:
    group: str
    name: str
    message: str


def _section(text: str, heading: str) -> str:
    start = text.index(heading)
    next_heading = text.find("\n## ", start + len(heading))
    return text[start:] if next_heading == -1 else text[start:next_heading]


def _load_function(module_name: str, function_name: str) -> Callable[..., object]:
    return getattr(importlib.import_module(module_name), function_name)


def _describe_check_failure(exc: BaseException, module_name: str, function_name: str) -> str:
    """Name the real problem behind a failing check.

    Two failure shapes used to be indistinguishable from a broken policy check, and
    both have bitten during a release closeout:

    - A dependency that cannot be imported. Several checks import a leaf module to
      assert a runtime contract (``callable(...)``, ``__all__`` contents, a re-export
      being the real class and not a wrapper), but importing a leaf still executes
      its package ``__init__``, which reaches the ``src.jobs`` composition root and
      pydantic. A local dependency upgrade then failed the check with a pydantic
      version error that read like the compat contract was broken.
    - An ``assert`` written without a message, which reports as an empty string and
      prints as ``[group] name`` followed by nothing.

    Both still fail the run: an unverifiable policy must not pass silently. This only
    makes the difference legible.
    """
    text = str(exc).strip()
    if isinstance(exc, ModuleNotFoundError) or "incompatible with the current" in text:
        return (
            f"This check could not verify its contract because its dependencies do not "
            f"import in this environment: {type(exc).__name__}: {text}\n"
            f"    That is local dependency drift, not a policy violation - the check "
            f"never ran. CI installs requirements-lock.txt, so CI verifies it properly. "
            f"Locally, run `python -m pip install -r requirements-lock.txt`."
        )
    if not text:
        return (
            f"{type(exc).__name__} was raised with no message, so this failure does not "
            f"say which contract broke. The check in `{module_name}.{function_name}` used "
            f"a bare `assert`; give it a message."
        )
    return text


def _run_python_check(group: str, module_name: str, function_name: str) -> GuardFailure | None:
    check = _load_function(module_name, function_name)
    try:
        parameters = inspect.signature(check).parameters
        if "repo_root" in parameters:
            check(repo_root=ROOT)
        else:
            check()
    except Exception as exc:  # noqa: BLE001 - guardrails should report all assertion/config failures.
        return GuardFailure(
            group, function_name, _describe_check_failure(exc, module_name, function_name)
        )
    return None


def _run_python_checks(group: str, checks: Iterable[tuple[str, str]]) -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for module_name, function_name in checks:
        failure = _run_python_check(group, module_name, function_name)
        if failure is not None:
            failures.append(failure)
    return failures


def _iter_doc_paths() -> list[Path]:
    docs = sorted((ROOT / "docs").rglob("*.md"))
    tools = sorted((ROOT / "tools").rglob("*.md"))
    return [ROOT / "README.md", ROOT / "CONTRIBUTING.md", *docs, *tools]


def _local_markdown_target(raw: str) -> str | None:
    target = raw.strip()
    if target.startswith("<") and target.endswith(">"):
        target = target[1:-1]
    if not target or target.startswith("#"):
        return None
    if target.startswith(("http://", "https://", "mailto:")):
        return None
    return target.split("#", 1)[0]


# `_out/` holds gitignored evidence -- perf runs, closeouts, probe bodies. A link
# to it cannot resolve in a fresh clone or in CI, where the directory never
# exists. Reading that as a broken doc link failed the docs group on every clean
# checkout: a discovery plan once named three `../../_out/perf-runs/...` artifacts
# that live only on the author's disk. The evidence is checked where it is
# produced, not by the doc-link guard.
def _points_at_gitignored_evidence(target: str, resolved: Path) -> bool:
    if "_out" in Path(target).parts:
        return True
    evidence_root = ROOT / "_out"
    return resolved == evidence_root or evidence_root in resolved.parents


def check_markdown_links() -> list[str]:
    missing: list[str] = []
    for doc_path in _iter_doc_paths():
        text = doc_path.read_text(encoding="utf-8")
        for raw_target in MARKDOWN_LINK_RE.findall(text):
            target = _local_markdown_target(raw_target)
            if target is None:
                continue
            resolved = (doc_path.parent / target).resolve()
            if _points_at_gitignored_evidence(target, resolved):
                continue
            if not resolved.exists():
                missing.append(f"{doc_path.relative_to(ROOT)} -> {target}")
    return missing


def _module_literal_constants(path: Path) -> dict[str, int | str]:
    """Module-level literal constants, read from source so the audit needs no imports."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return {}
    values: dict[str, int | str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target, value = node.targets[0], node.value
        elif isinstance(node, ast.AnnAssign) and node.value is not None:
            target, value = node.target, node.value
        else:
            continue
        if not isinstance(target, ast.Name) or not isinstance(value, ast.Constant):
            continue
        literal = value.value
        if isinstance(literal, (int, str)) and not isinstance(literal, bool):
            values[target.id] = literal
    return values


def _argparse_literal_defaults(path: Path) -> dict[str, int | str]:
    """Literal defaults declared by ``add_argument("--flag", default=...)`` calls."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (OSError, SyntaxError):
        return {}
    values: dict[str, int | str] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        function = node.func
        if not (isinstance(function, ast.Attribute) and function.attr == "add_argument"):
            continue
        if not node.args:
            continue
        flag = node.args[0]
        if not isinstance(flag, ast.Constant) or not isinstance(flag.value, str):
            continue
        if not flag.value.startswith("--"):
            continue
        default = next(
            (keyword.value for keyword in node.keywords if keyword.arg == "default"), None
        )
        if (
            isinstance(default, ast.Constant)
            and isinstance(default.value, (int, str))
            and not isinstance(default.value, bool)
        ):
            values[flag.value] = default.value
    return values


def _documented_default_value(raw: str) -> int | str:
    """Read a documented default as the type the constants table uses."""
    text = raw.strip().strip("`").replace(",", "").strip()
    if text.isdigit():
        return int(text)
    return _NUMBER_WORDS.get(text.lower(), text)


def check_documented_fetcher_defaults(repo_root: Path = ROOT) -> list[str]:
    """Every documented fetcher default must equal the literal that owns it.

    The expected value is read from source rather than imported: the guardrail must run in
    the lint lane, where importing `src.jobs` can drag in the composition root. A shared
    default is read as its module-level literal constant; an inline argparse default is read
    from ``add_argument(default=...)`` and must stay a literal.
    """
    failures: list[str] = []
    constants_by_file: dict[str, dict[str, int | str]] = {}
    argparse_by_file: dict[str, dict[str, int | str]] = {}
    docs: dict[str, str | None] = {}
    for entry in DOCUMENTED_FETCHER_DEFAULTS:
        if entry.doc_path not in docs:
            try:
                docs[entry.doc_path] = (repo_root / entry.doc_path).read_text(encoding="utf-8")
            except OSError:
                docs[entry.doc_path] = None
        text = docs[entry.doc_path]
        if text is None:
            failures.append(
                f"{entry.doc_path} is missing, so the documented `{entry.label}` default "
                "cannot be checked."
            )
            continue
        has_constant = bool(entry.constant_path and entry.constant_name)
        has_argparse = bool(entry.argparse_path and entry.argparse_flag)
        if has_constant == has_argparse:
            failures.append(
                f"DOCUMENTED_FETCHER_DEFAULTS entry for `{entry.label}` must name exactly "
                "one source: a module constant or an argparse literal."
            )
            continue
        if has_argparse:
            if entry.argparse_path not in argparse_by_file:
                argparse_by_file[entry.argparse_path] = _argparse_literal_defaults(
                    repo_root / entry.argparse_path
                )
            expected = argparse_by_file[entry.argparse_path].get(entry.argparse_flag)
            source = f"{entry.argparse_path}::`{entry.argparse_flag}`"
        else:
            if entry.constant_path not in constants_by_file:
                constants_by_file[entry.constant_path] = _module_literal_constants(
                    repo_root / entry.constant_path
                )
            expected = constants_by_file[entry.constant_path].get(entry.constant_name)
            source = f"{entry.constant_path}::{entry.constant_name}"
        if expected is None:
            failures.append(
                f"{entry.doc_path} checks `{entry.label}` against {source}, but that "
                f"{'argparse literal' if has_argparse else 'module-level literal constant'} "
                "does not exist."
            )
            continue
        matches = re.findall(entry.pattern, text)
        if len(matches) != 1:
            failures.append(
                f"{entry.doc_path} states the `{entry.label}` default {len(matches)} times "
                f"(expected exactly one match for `{entry.pattern}`). Restore the claim, or "
                "remove its entry from DOCUMENTED_FETCHER_DEFAULTS."
            )
            continue
        documented = _documented_default_value(matches[0])
        if documented != expected:
            failures.append(
                f"{entry.doc_path} documents `{entry.label}` as `{matches[0]}`, but "
                f"{source} is `{expected}`. Update the doc, or change the "
                f"{'argparse default' if has_argparse else 'constant'} if the new default "
                "is intended."
            )
    return failures


def check_repo_root_structure() -> list[str]:
    failures: list[str] = []
    required_root_files = (
        "index.html",
        "jobs.html",
        "saved.html",
        "admin.html",
        "theme.js",
        "frontend-runtime-config.js",
    )
    moved_root_support_files = (
        "admin-config.js",
        "app-local-data-client.js",
        "local-data-client.js",
        "desktop-local-data-client.js",
        "jobs-state.js",
        "jobs-parsing-utils.js",
        "saved-zip-utils.js",
    )
    required_frontend_owners = (
        "frontend/shared/config/admin-config.js",
        "frontend/shared/local-data/app-client.js",
        "frontend/shared/local-data/browser-client.js",
        "frontend/shared/local-data/desktop-client.js",
        "frontend/jobs/state.js",
        "frontend/jobs/parsing-utils.js",
        "frontend/saved/zip-utils.js",
    )

    for rel_path in required_root_files:
        if not (ROOT / rel_path).exists():
            failures.append(f"required root asset missing: {rel_path}")
    if not (ROOT / "styles").is_dir():
        failures.append("required root styles directory missing: styles")
    for rel_path in moved_root_support_files:
        if (ROOT / rel_path).exists():
            failures.append(f"support module drifted back to repo root: {rel_path}")
    for rel_path in required_frontend_owners:
        if not (ROOT / rel_path).exists():
            failures.append(f"relocated support module missing: {rel_path}")

    owner_expectations = {
        "scripts/run_startup_probe_pair.py": 'PAIR_ARTIFACT_ROOT = ROOT / ".tmp" / "packaged-desktop-smoke-pair"',
        "tests/helpers/temp_paths.py": '.tmp" / "pytest',
        "src/packaged_desktop_smoke.py": '.tmp" / "packaged-desktop-smoke',
        "probes/packaged_desktop_double_launch_probe.py": '.tmp" / "probes" / "double-launch',
        "tests/frontend/packaged-desktop-smoke.mjs": ".tmp/packaged-desktop-smoke/",
        "tests/frontend/packaged-desktop-smoke.first-run-jobs.mjs": ".tmp/packaged-desktop-smoke/",
        "tests/frontend/packaged-desktop-smoke.jobs-pipeline.mjs": ".tmp/packaged-desktop-smoke/",
        "playwright.config.js": ".tmp/playwright/test-results",
        ".github/workflows/build-portable-exe.yml": ".tmp/packaged-desktop-smoke",
    }
    forbidden_tokens = (".codex-tmp/", ".codex-tmp\\", "test-results/")
    for rel_path, expected_token in owner_expectations.items():
        text = (ROOT / rel_path).read_text(encoding="utf-8")
        if expected_token not in text:
            failures.append(f"{rel_path} should reference the .tmp-owned path")
        for forbidden in forbidden_tokens:
            if forbidden in text:
                failures.append(f"{rel_path} should not reference stale temp root `{forbidden}`")
    return failures


def check_runtime_facade_usage() -> list[str]:
    jobs_root = ROOT / "src" / "jobs"
    runtime_module = jobs_root / "adapters" / "_runtime.py"
    failures: list[str] = []
    if runtime_module.exists():
        failures.append("src/jobs/adapters/_runtime.py should not return.")
    offenders = []
    for path in jobs_root.rglob("*.py"):
        if "_runtime.facade(" in path.read_text(encoding="utf-8"):
            offenders.append(str(path.relative_to(ROOT)))
    if offenders:
        failures.append("Found retired `_runtime.facade()` usage:\n- " + "\n- ".join(offenders))
    return failures


def _bridge_api_import_failures(
    paths: Iterable[Path], *, import_scope: str, reference_scope: str
) -> list[str]:
    failures: list[str] = []
    for path in sorted(paths):
        rel_path = path.relative_to(ROOT).as_posix()

        text = path.read_text(encoding="utf-8")
        try:
            tree = ast.parse(text, filename=rel_path)
        except SyntaxError as exc:
            failures.append(f"{rel_path} could not be parsed: {exc}")
            continue

        bridge_api_import_lines: list[int] = []
        bridge_api_reference_lines: list[int] = []
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.ImportFrom)
                and node.module == "src.bridge.api"
                and any(alias.name == "BridgeApi" for alias in node.names)
            ):
                bridge_api_import_lines.append(node.lineno)
            elif isinstance(node, ast.Import) and any(
                alias.name == "src.bridge.api" for alias in node.names
            ):
                bridge_api_import_lines.append(node.lineno)
            elif (
                isinstance(node, ast.ImportFrom)
                and node.module == "src.bridge"
                and any(alias.name == "api" for alias in node.names)
            ):
                bridge_api_import_lines.append(node.lineno)
            elif isinstance(node, ast.Name) and node.id == "BridgeApi":
                bridge_api_reference_lines.append(node.lineno)
            elif isinstance(node, ast.Attribute) and node.attr == "BridgeApi":
                bridge_api_reference_lines.append(node.lineno)

        if bridge_api_import_lines:
            failures.append(
                f"{rel_path} imports BridgeApi at lines {sorted(set(bridge_api_import_lines))}; "
                f"{import_scope} must depend on narrow capability protocols."
            )
        if bridge_api_reference_lines:
            failures.append(
                f"{rel_path} references BridgeApi at lines "
                f"{sorted(set(bridge_api_reference_lines))}; {reference_scope} must type against "
                "narrow capability protocols."
            )
    return failures


def check_bridge_route_bridge_api_imports() -> list[str]:
    route_root = ROOT / "src" / "bridge" / "routes"
    if not route_root.is_dir():
        return [f"bridge route directory is missing: {route_root.relative_to(ROOT)}"]
    return _bridge_api_import_failures(
        route_root.glob("*.py"),
        import_scope="route modules",
        reference_scope="route modules",
    )


def check_bridge_server_bridge_api_imports() -> list[str]:
    server_root = ROOT / "src" / "bridge" / "server"
    if not server_root.is_dir():
        return [f"bridge server directory is missing: {server_root.relative_to(ROOT)}"]
    return _bridge_api_import_failures(
        server_root.glob("*.py"),
        import_scope="bridge server modules",
        reference_scope="bridge server modules",
    )


def check_bridge_production_bridge_api_imports() -> list[str]:
    source_root = ROOT / "src"
    if not source_root.is_dir():
        return [f"source directory is missing: {source_root.relative_to(ROOT)}"]
    paths = [
        path
        for path in source_root.rglob("*.py")
        if path.relative_to(ROOT).as_posix() not in BRIDGE_API_COMPOSITION_MODULES
    ]
    return _bridge_api_import_failures(
        paths,
        import_scope="production modules outside bridge composition",
        reference_scope="production modules outside bridge composition",
    )


def _load_line_budget_baseline() -> dict[str, object]:
    return json.loads(BASELINE_PATH.read_text(encoding="utf-8"))


def _matches_any(rel_path: str, patterns: Iterable[str]) -> bool:
    return any(fnmatch.fnmatch(rel_path, pattern) for pattern in patterns)


def _line_count(path: Path) -> int:
    return len(path.read_text(encoding="utf-8").splitlines())


def check_line_budget() -> list[str]:
    baseline = _load_line_budget_baseline()
    default_budget = int(baseline["default_budget"])
    integration_budget = int(baseline["integration_budget"])
    excluded_globs = tuple(baseline["excluded_globs"])
    integration_globs = tuple(baseline["integration_globs"])
    baselined_files = dict(baseline["files"])
    failures: list[str] = []

    for path in sorted((ROOT / "tests").rglob("*")):
        if not path.is_file() or path.suffix not in {".py", ".mjs"}:
            continue
        rel_path = path.relative_to(ROOT).as_posix()
        if _matches_any(rel_path, excluded_globs):
            continue

        budget = integration_budget if _matches_any(rel_path, integration_globs) else default_budget
        allowed = int(baselined_files.get(rel_path, budget))
        line_count = _line_count(path)
        if line_count > allowed:
            if rel_path in baselined_files:
                failures.append(f"{rel_path} has {line_count} lines; baseline is {allowed}.")
            else:
                failures.append(f"{rel_path} has {line_count} lines; budget is {budget}.")

    return failures


def _load_deferred_source_budget() -> dict[str, object]:
    return json.loads(DEFERRED_SOURCE_BUDGET_PATH.read_text(encoding="utf-8"))


def check_deferred_source_line_budget() -> list[str]:
    failures: list[str] = []
    try:
        payload = _load_deferred_source_budget()
    except OSError as exc:
        return [f"deferred source budget file is missing: {exc}"]
    except json.JSONDecodeError as exc:
        return [f"deferred source budget file is not valid JSON: {exc}"]

    entries = payload.get("files") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        return ["deferred source budget must be an object with a `files` list."]

    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            failures.append(f"deferred source budget entry {index} must be an object.")
            continue

        rel_path = str(entry.get("path") or "").strip().replace("\\", "/")
        max_lines = entry.get("max_lines")
        rationale = str(entry.get("rationale") or "").strip()

        if not rel_path:
            failures.append(f"deferred source budget entry {index} must include a path.")
            continue
        if Path(rel_path).is_absolute() or ".." in Path(rel_path).parts:
            failures.append(
                f"deferred source budget entry {index} path must be repo-relative: {rel_path}"
            )
            continue
        if not isinstance(max_lines, int) or max_lines <= 0:
            failures.append(
                f"deferred source budget entry {index} for {rel_path} must include a positive integer max_lines."
            )
            continue
        if not rationale:
            failures.append(
                f"deferred source budget entry {index} for {rel_path} must include a non-empty rationale."
            )
            continue

        path = ROOT / rel_path
        if not path.is_file():
            failures.append(f"{rel_path} is listed in deferred source budget but does not exist.")
            continue

        line_count = _line_count(path)
        if line_count > max_lines:
            failures.append(
                f"{rel_path} has {line_count} lines; deferred source budget is {max_lines}."
            )

    return failures


def _suppression_codes(line: str) -> list[str]:
    if "# noqa:" in line:
        raw_codes = line.split("# noqa:", 1)[1].strip().split()[0]
        return [code.strip() for code in raw_codes.split(",") if code.strip()]
    if "# noqa" in line:
        return ["noqa-unspecified"]
    if "# type: ignore" in line:
        return ["type-ignore"]
    if "# pyright:" in line:
        return ["pyright"]
    if "# mypy:" in line:
        return ["mypy"]
    return []


def _count_source_suppressions() -> tuple[int, Counter[str], Counter[tuple[str, str]]]:
    total = 0
    by_code: Counter[str] = Counter()
    by_code_file: Counter[tuple[str, str]] = Counter()
    for path in sorted((ROOT / "src").rglob("*.py")):
        rel_path = path.relative_to(ROOT).as_posix()
        for line in path.read_text(encoding="utf-8").splitlines():
            codes = _suppression_codes(line)
            if not codes:
                continue
            total += 1
            by_code.update(codes)
            by_code_file.update((code, rel_path) for code in codes)
    return total, by_code, by_code_file


def check_source_suppression_budget() -> list[str]:
    failures: list[str] = []
    try:
        payload = json.loads(SOURCE_SUPPRESSION_BUDGET_PATH.read_text(encoding="utf-8"))
    except OSError as exc:
        return [f"source suppression budget file is missing: {exc}"]
    except json.JSONDecodeError as exc:
        return [f"source suppression budget file is not valid JSON: {exc}"]

    if not isinstance(payload, dict):
        return ["source suppression budget must be a JSON object."]
    if str(payload.get("scope") or "") != "src":
        failures.append("source suppression budget scope must be `src`.")
    max_total = payload.get("max_total_comments")
    if not isinstance(max_total, int) or max_total < 0:
        failures.append("source suppression budget must include non-negative max_total_comments.")
        max_total = 0
    max_by_code = payload.get("max_by_code")
    if not isinstance(max_by_code, dict) or not max_by_code:
        failures.append("source suppression budget must include a non-empty max_by_code object.")
        max_by_code = {}
    for code, budget in max_by_code.items():
        if not isinstance(code, str) or not code.strip():
            failures.append("source suppression budget codes must be non-empty strings.")
        if not isinstance(budget, int) or budget < 0:
            failures.append(f"source suppression budget for {code!r} must be non-negative.")
    allowed_by_code_file = payload.get("allowed_by_code_file", {})
    if not isinstance(allowed_by_code_file, dict):
        failures.append("source suppression budget allowed_by_code_file must be an object.")
        allowed_by_code_file = {}
    for code, paths in allowed_by_code_file.items():
        if not isinstance(code, str) or not code.strip():
            failures.append(
                "source suppression budget allowed_by_code_file codes must be non-empty strings."
            )
            continue
        if not isinstance(paths, list) or not paths:
            failures.append(
                f"source suppression budget allowed files for {code!r} must be a non-empty list."
            )
            continue
        for path in paths:
            if not isinstance(path, str) or not path.startswith("src/"):
                failures.append(
                    f"source suppression budget allowed file for {code!r} must be a repo-relative src path."
                )
    if not str(payload.get("rationale") or "").strip():
        failures.append("source suppression budget must include a non-empty rationale.")
    if failures:
        return failures

    total, by_code, by_code_file = _count_source_suppressions()
    if total > max_total:
        failures.append(f"src has {total} suppression comments; budget is {max_total}.")
    for code, count in sorted(by_code.items()):
        budget = int(max_by_code.get(code, -1))
        if budget < 0:
            failures.append(f"src has unbudgeted suppression code {code}: {count}.")
        elif count > budget:
            failures.append(f"src has {count} {code} suppressions; budget is {budget}.")
    for code, paths in sorted(allowed_by_code_file.items()):
        allowed_paths = set(paths)
        for observed_code, rel_path in sorted(by_code_file):
            if observed_code == code and rel_path not in allowed_paths:
                failures.append(
                    f"src has {code} suppression in {rel_path}; allowed files are {sorted(allowed_paths)}."
                )
    return failures


def _load_fixture_reference_allowlist() -> tuple[set[str], list[str]]:
    if not FIXTURE_REFERENCE_ALLOWLIST_PATH.exists():
        return set(), []
    try:
        entries = json.loads(FIXTURE_REFERENCE_ALLOWLIST_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return set(), [f"fixture allowlist is not valid JSON: {exc}"]
    if not isinstance(entries, list):
        return set(), ["fixture allowlist must be a JSON list."]

    allowed: set[str] = set()
    failures: list[str] = []
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            failures.append(f"fixture allowlist entry {index} must be an object.")
            continue
        path = str(entry.get("path") or "").strip().replace("\\", "/")
        reason = str(entry.get("reason") or "").strip()
        if not path or not reason:
            failures.append(
                f"fixture allowlist entry {index} must include non-empty path and reason."
            )
            continue
        allowed.add(path)
    return allowed, failures


def _iter_fixture_reference_sources() -> Iterable[Path]:
    source_roots = ("tests", "tools", "src", "frontend", "scripts")
    suffixes = {".py", ".mjs", ".js", ".json", ".md", ".yml", ".yaml", ".toml"}
    excluded_parts = {".git", ".tmp", "node_modules", "__pycache__", "dist", "_out"}
    for root_name in source_roots:
        root = ROOT / root_name
        if not root.exists():
            continue
        for path in root.rglob("*"):
            if not path.is_file() or path.suffix not in suffixes:
                continue
            rel_parts = set(path.relative_to(ROOT).parts)
            if rel_parts & excluded_parts:
                continue
            if path.is_relative_to(ROOT / "tests" / "fixtures"):
                continue
            yield path


def check_fixture_references() -> list[str]:
    allowed, failures = _load_fixture_reference_allowlist()
    reference_texts = [
        path.read_text(encoding="utf-8", errors="ignore")
        for path in _iter_fixture_reference_sources()
    ]
    combined_text = "\n".join(reference_texts)

    for fixture_path in sorted((ROOT / "tests" / "fixtures").rglob("*")):
        if not fixture_path.is_file():
            continue
        rel_path = fixture_path.relative_to(ROOT).as_posix()
        if rel_path in allowed:
            continue
        rel_from_fixtures = fixture_path.relative_to(ROOT / "tests" / "fixtures").as_posix()
        tokens = {rel_path, rel_path.replace("/", "\\"), rel_from_fixtures, fixture_path.name}
        if not any(token in combined_text for token in tokens):
            failures.append(f"{rel_path} is not referenced by any test, helper, or source file.")

    return failures


def check_bundle_manifest_completeness(
    repo_root: Path = ROOT,
    *,
    ship_filenames: Iterable[str] | None = None,
    non_shipping_filenames: Iterable[str] | None = None,
) -> list[str]:
    """Every top-level src module is shipped or explicitly declared, and none stale.

    A top-level ``src/*.py|*.json`` file must appear in the ship-bundle manifest
    (``APP_RUNTIME_SCRIPTS``) or be listed as intentional build/container/dev tooling
    (``NON_SHIPPING_TOP_LEVEL_MODULES``). Every manifest entry must still exist on disk.
    """
    root = Path(repo_root)
    src_root = root / "src"
    if not src_root.is_dir():
        return [f"source directory is missing: {src_root.relative_to(root)}"]
    shipped = (
        set(ship_filenames) if ship_filenames is not None else set(SHIP_BUNDLE_APP_RUNTIME_SCRIPTS)
    )
    non_shipping = (
        set(non_shipping_filenames)
        if non_shipping_filenames is not None
        else set(SHIP_BUNDLE_NON_SHIPPING_MODULES)
    )
    relevant_suffixes = {".py", ".json"}
    on_disk = {
        entry.name
        for entry in src_root.iterdir()
        if entry.is_file() and entry.suffix in relevant_suffixes
    }
    failures: list[str] = []
    for filename in sorted(on_disk - shipped - non_shipping):
        failures.append(
            f"{filename} is in src/ but missing from the ship-bundle manifest "
            "(scripts/ship_bundle_manifest.py): add it to APP_RUNTIME_SCRIPTS if it is a "
            "packaged runtime module, or to NON_SHIPPING_TOP_LEVEL_MODULES if it is "
            "build/container/dev tooling."
        )
    for filename in sorted(shipped - on_disk):
        failures.append(
            f"ship-bundle manifest lists src/{filename} but it does not exist "
            "(stale entry — remove it or add the file)."
        )
    return failures


def _failure_from_messages(group: str, name: str, messages: list[str]) -> GuardFailure | None:
    if messages:
        return GuardFailure(group, name, "\n".join(messages))
    return None


def run_docs_group() -> list[GuardFailure]:
    checks = [
        ("release_docs_policy", name)
        for name in (
            "test_release_guide_is_canonical_single_source",
            "test_release_docs_cover_the_current_public_release_line",
            "test_changelog_keeps_unreleased_above_versioned_rollup",
            "test_changelog_clamps_released_sections",
            "test_changelog_archive_holds_evicted_sections",
            "test_changelog_holds_no_unpublished_section_above_the_last_release_tag",
            "test_changelog_rule_lists_match_registered_guardrails",
            "test_no_change_is_claimed_by_two_release_sections",
            "test_top_release_notes_stay_user_readable",
            "test_release_notes_artifact_matches_current_version",
            "test_local_setup_points_to_canonical_commands_and_docs",
            "test_ai_bootstrap_sequence_is_single_path",
            "test_docs_workflow_is_indexed_and_linked_for_contributors",
            "test_runtime_and_tool_configs_keep_separate_ownership",
            "test_serena_tooling_is_first_class_for_codex_and_opencode",
            "test_tracked_mcp_configs_declare_the_same_launches",
            "test_basic_memory_doc_matches_tracked_client_launch_shapes",
            "test_basic_memory_recovery_documents_a_wal_safe_backup",
            "test_docs_avoid_stale_archive_and_generated_artifact_links",
            "test_ai_docs_classify_compatibility_surfaces",
            "test_ai_docs_use_exact_frontend_syntax_example",
            "test_readme_is_product_overview_not_ai_entrypoint",
            "test_package_json_build_aliases_use_leaf_builders",
            "test_release_and_setup_docs_use_canonical_packaged_smoke_commands",
            "test_testing_doc_owns_verification_matrix",
            "test_release_guide_uses_canonical_release_preflight",
            "test_active_docs_avoid_stale_runtime_and_test_guidance",
            "test_index_routes_current_process_docs_only",
            "test_contributing_points_startup_perf_changes_to_canonical_architecture_doc",
            "test_plan_lifecycle_tripwires",
        )
    ]
    # The generalized rule-list audit owns its own module: it holds every documented rule count
    # to its list, not only the changelog's, so it is not a release-doc check.
    checks += [("rule_list_policy", "test_documented_rule_lists_name_their_enforcement")]
    failures = _run_python_checks("docs", checks)
    markdown_failure = _failure_from_messages(
        "docs", "check_markdown_links", check_markdown_links()
    )
    if markdown_failure:
        failures.append(markdown_failure)
    fetcher_defaults_failure = _failure_from_messages(
        "docs",
        "check_documented_fetcher_defaults",
        check_documented_fetcher_defaults(),
    )
    if fetcher_defaults_failure:
        failures.append(fetcher_defaults_failure)
    return failures


def run_workflow_group() -> list[GuardFailure]:
    checks = [
        ("workflow_policy", name)
        for name in (
            "test_release_workflow_uses_canonical_test_entrypoints",
            "test_lint_workflow_uses_canonical_precommit_entrypoints",
            "test_ci_test_tooling_is_pinned_and_every_consumer_installs_it",
            "test_lint_workflow_runs_for_every_pull_request",
            "test_github_workflows_use_project_node_runtime_and_playwright_bridge_owner",
            "test_release_workflow_installs_both_playwright_runtimes",
            "test_release_workflow_playwright_cache_guard_selects_both_consumers",
            "test_release_workflow_playwright_cache_guard_passes_and_fails_correctly",
            "test_workflows_running_frontend_unit_install_node_playwright",
            "test_release_workflow_passes_ship_zip_to_update_manifest",
            "test_release_workflow_bounds_release_gate_runtime",
            "test_release_workflow_uploads_smoke_artifacts_when_cancelled",
            "test_precommit_gate_excludes_tracked_runtime_data",
            "test_runtime_owned_data_files_are_tracked",
            "test_runtime_owned_untracked_data_files_stay_untracked",
            "test_precommit_gate_reports_the_failing_stage",
            "test_hooks_path_is_wired_and_bypass_is_prohibited",
            "test_pre_push_hook_gates_release_tags",
            "test_shell_hooks_have_no_backticks_in_case_branch_comments",
            "test_lint_workflow_enforces_ruff_import_sorting",
            "test_lint_workflow_enforces_source_complexity_baseline",
            "test_package_json_exposes_repo_guardrails_entrypoint",
            "test_package_json_uses_direct_frontend_unit_discovery",
            "test_package_json_exposes_python_security_audit_entrypoint",
            "test_package_json_exposes_js_security_audit_entrypoint",
            "test_pre_push_hook_uses_timed_lint_default_and_explicit_full_ci_mode",
            "test_pre_commit_hook_runs_lint_gate",
            "test_package_json_dev_pipeline_uses_module_entrypoint",
            "test_package_json_packaged_smoke_scripts_use_direct_dist_by_default",
            "test_package_json_perf_scripts_reuse_existing_perf_entrypoints",
            "test_release_publication_waits_for_every_channel",
            "test_release_publication_is_a_draft_until_every_asset_is_confirmed",
            "test_release_asset_confirmation_rejects_a_partial_release",
            "test_release_publish_sequence_undrafts_only_after_confirmation",
            "test_a_tag_publishes_only_through_the_release_workflow",
            "test_container_image_installs_the_playwright_driver_runtime",
        )
    ]
    # Q7: a test_* in a policy module is not a test until a group names it. Three
    # such functions went unexecuted here before this check existed, and the fix
    # had to be made by hand twice.
    checks += [
        ("policy_wiring_policy", name)
        for name in (
            "test_every_policy_check_is_registered_in_a_group",
            "test_registered_policy_checks_all_exist",
            "test_registered_policy_checks_are_callable_by_the_runner",
        )
    ]
    failures = _run_python_checks("workflow", checks)
    workflow_syntax_failure = _failure_from_messages(
        "workflow", "check_workflow_syntax", check_workflow_syntax()
    )
    if workflow_syntax_failure:
        failures.append(workflow_syntax_failure)
    return failures


# In-process compat checks, in reporting order. Each entry keeps the import used
# statically; the runner reads the current module attribute so a wiring test can
# replace one check and stub the rest without running a dozen repository scans.
COMPAT_CHECKS: tuple[tuple[str, Callable[[], list[str]]], ...] = (
    ("check_bridge_api_field_inventory", check_bridge_api_field_inventory),
    ("check_task_run_start_owner_fields", check_task_run_start_owner_fields),
    ("check_bridge_production_bridge_api_imports", check_bridge_production_bridge_api_imports),
    ("check_bridge_server_bridge_api_imports", check_bridge_server_bridge_api_imports),
    ("check_desktop_update_facade_inventory", check_desktop_update_facade_inventory),
    (
        "check_desktop_update_root_dependency_inventory",
        check_desktop_update_root_dependency_inventory,
    ),
    (
        "check_desktop_updater_root_dependency_inventory",
        check_desktop_updater_root_dependency_inventory,
    ),
    ("check_update_manager_facade_inventory", check_update_manager_facade_inventory),
    (
        "check_update_manager_runtime_facade_inventory",
        check_update_manager_runtime_facade_inventory,
    ),
)


def run_compat_group() -> list[GuardFailure]:
    excluded = {
        "test_discovered_python_test_files_define_real_tests",
        "test_frontend_test_patterns_disallow_generated_manifest_aggregators",
    }
    module = importlib.import_module("suite_contract_policy")
    checks = [
        ("suite_contract_policy", name)
        for name, value in inspect.getmembers(module, inspect.isfunction)
        if name.startswith("test_") and name not in excluded
    ]
    failures = _run_python_checks("compat", checks)
    for name, default in COMPAT_CHECKS:
        check = globals().get(name, default)
        failure = _failure_from_messages("compat", name, check())
        if failure:
            failures.append(failure)
    return failures


def run_routes_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for name, messages in (
        ("check_bridge_route_inventory", check_bridge_route_inventory()),
        (
            "check_bridge_route_bridge_api_imports",
            check_bridge_route_bridge_api_imports(),
        ),
    ):
        failure = _failure_from_messages("routes", name, messages)
        if failure:
            failures.append(failure)
    return failures


def run_frontend_group() -> list[GuardFailure]:
    completed = subprocess.run(
        ["node", "--test", "--test-reporter=dot", str(FRONTEND_GUARDRAILS)],
        cwd=ROOT,
        capture_output=True,
        check=False,
        text=True,
    )
    if completed.returncode == 0:
        return []
    output = "\n".join(part for part in (completed.stdout, completed.stderr) if part)
    return [GuardFailure("frontend", "frontend_structure_guardrails", output.strip())]


def run_repo_root_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for name, messages in (
        ("check_repo_root_structure", check_repo_root_structure()),
        ("check_runtime_facade_usage", check_runtime_facade_usage()),
    ):
        failure = _failure_from_messages("repo-root", name, messages)
        if failure:
            failures.append(failure)
    return failures


def run_test_shape_group() -> list[GuardFailure]:
    checks = [
        ("suite_contract_policy", "test_discovered_python_test_files_define_real_tests"),
        (
            "suite_contract_policy",
            "test_frontend_test_patterns_disallow_generated_manifest_aggregators",
        ),
    ]
    return _run_python_checks("test-shape", checks)


def run_timing_group() -> list[GuardFailure]:
    """New wall-clock assertions in tests, ratcheted against an empty baseline.

    A test that compares an elapsed reading to a literal measures the host, and
    the reading is still a clock read after it was stored in a payload field,
    averaged over samples, or returned by a module-local helper, so the detector
    follows it there. The structural
    replacements live in ``tests/helpers/timing.py``; a deliberate deadline
    declares itself with ``# timing-ok: <reason>``. Every existing bound carries
    that marker, so the baseline holds no debt and any unmarked comparison is a
    new one.
    """
    failures: list[GuardFailure] = []
    # One scan feeds both checks: parsing and analysing the suite twice was most of
    # this group's runtime, not the assertions themselves.
    findings = collect_findings(ROOT)
    uncovered = check_timing_assertions(ROOT, findings)
    stale = check_timing_assertion_stale_baseline(ROOT, findings)

    if uncovered:
        report = "\n".join(uncovered)
        failures.append(
            GuardFailure(
                "timing",
                "check_timing_assertions",
                "wall-clock assertion added; assert the structure instead "
                "(tests/helpers/timing.py: ScriptedClock/EventLog/forbid), or mark a "
                f"deliberate deadline with `# timing-ok: <reason>`:\n\n{report}",
            )
        )

    stale_failure = _failure_from_messages("timing", "check_timing_assertion_stale_baseline", stale)
    if stale_failure:
        failures.append(stale_failure)
    return failures


def run_fixtures_group() -> list[GuardFailure]:
    failure = _failure_from_messages(
        "fixtures", "check_fixture_references", check_fixture_references()
    )
    return [failure] if failure else []


def run_release_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for name, messages in (
        ("check_ship_bundle_embedded_version", check_ship_bundle_embedded_version()),
        ("check_portable_zip_embedded_version", check_portable_zip_embedded_version()),
        ("check_desktop_update_manifest_version", check_desktop_update_manifest_version()),
        (
            "check_release_asset_producers_use_the_contract",
            check_release_asset_producers_use_the_contract(),
        ),
        (
            "check_build_linux_update_rehearsal_uses_the_contract",
            check_build_linux_update_rehearsal_uses_the_contract(),
        ),
        (
            "check_runtime_manifest_names_match_the_contract",
            check_runtime_manifest_names_match_the_contract(),
        ),
    ):
        failure = _failure_from_messages("release", name, messages)
        if failure:
            failures.append(failure)
    # The container shipped-code version gate stops container code from shipping to
    # the GHCR/Umbrel channel under a frozen version string. The commit hook asks for the
    # pending check: the window cannot see a commit that does not exist yet, so the
    # old arrangement let the offending commit land and only failed afterwards.
    # Pre-push and CI check the whole window, which also catches commits that were
    # made with hooks disabled.
    if _PENDING_CONTAINER_VERSION_GATE:
        failure = _failure_from_messages(
            "release",
            "check_pending_shipped_code_version_gate",
            check_pending_shipped_code_version_gate(),
        )
    else:
        failure = _failure_from_messages(
            "release",
            "check_container_shipped_code_version_gate",
            check_container_shipped_code_version_gate(),
        )
    if failure:
        failures.append(failure)
    return failures


def run_line_budget_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for name, messages in (
        ("check_line_budget", check_line_budget()),
        ("check_deferred_source_line_budget", check_deferred_source_line_budget()),
        ("check_source_suppression_budget", check_source_suppression_budget()),
    ):
        failure = _failure_from_messages("line-budget", name, messages)
        if failure:
            failures.append(failure)
    return failures


def run_loc_group() -> list[GuardFailure]:
    """Tracked source line budget: no area grows, no reduction goes un-ratcheted."""
    failure = _failure_from_messages("loc", "check_loc_budget", check_loc_budget(ROOT))
    return [failure] if failure is not None else []


def run_eol_group() -> list[GuardFailure]:
    """Working-tree bytes against the `.gitattributes` EOL contract.

    The per-file check is deliberately paired with the root-rule check: an
    absent or narrowed `* text=auto eol=lf` would leave every tracked file
    without an `eol` constraint, and the scan would pass while meaning nothing.
    """
    failures: list[GuardFailure] = []
    for name, messages in (
        ("check_root_eol_contract", check_root_eol_contract(ROOT)),
        ("check_worktree_eol_contract", check_worktree_eol_contract(ROOT)),
    ):
        failure = _failure_from_messages("eol", name, messages)
        if failure is not None:
            failures.append(failure)
    return failures


def run_bundle_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    completeness = _failure_from_messages(
        "bundle",
        "check_bundle_manifest_completeness",
        check_bundle_manifest_completeness(repo_root=ROOT),
    )
    if completeness is not None:
        failures.append(completeness)
    return failures


def run_registry_group() -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    uncovered = _failure_from_messages(
        "registry",
        "check_active_seed_twin_career_urls",
        check_active_seed_twin_career_urls(repo_root=ROOT),
    )
    stale = _failure_from_messages(
        "registry",
        "check_active_seed_stale_baseline",
        check_active_seed_stale_baseline(repo_root=ROOT),
    )
    definitions = _failure_from_messages(
        "registry",
        "check_active_seed_definitions",
        check_active_seed_definitions(repo_root=ROOT),
    )
    inline_assets = _failure_from_messages(
        "registry",
        "check_active_seed_no_inline_asset_urls",
        check_active_seed_no_inline_asset_urls(repo_root=ROOT),
    )
    duplicate_ids = _failure_from_messages(
        "registry",
        "check_active_seed_duplicate_ids",
        check_active_seed_duplicate_ids(repo_root=ROOT),
    )
    malformed_pages = _failure_from_messages(
        "registry",
        "check_active_seed_no_malformed_page_refs",
        check_active_seed_no_malformed_page_refs(repo_root=ROOT),
    )
    not_registrations = _failure_from_messages(
        "registry",
        "check_active_seed_rows_are_registrations",
        check_active_seed_rows_are_registrations(repo_root=ROOT),
    )
    for failure in (
        uncovered,
        stale,
        definitions,
        inline_assets,
        duplicate_ids,
        malformed_pages,
        not_registrations,
    ):
        if failure is not None:
            failures.append(failure)
    return failures


def run_duplication_group() -> list[GuardFailure]:
    """Duplicate function bodies: warn-only until the baseline is trusted.

    The baseline is seeded from the patterns present when the gate landed, so a
    *new* duplicate body is reported but does not fail the run yet. Flip
    ``DUP_GATE_ENFORCING`` to True once the warn output has stayed empty for a
    few changes.
    """
    failures: list[GuardFailure] = []
    # One pass over the tree feeds both checks; the second scan was pure repeat.
    patterns = collect_duplicate_patterns(ROOT)
    uncovered = check_duplicate_function_bodies(repo_root=ROOT, patterns=patterns)
    stale = check_duplicate_bodies_stale_baseline(repo_root=ROOT, patterns=patterns)

    if uncovered:
        report = "\n\n".join(uncovered)
        if DUP_GATE_ENFORCING:
            failures.append(
                GuardFailure(
                    "duplication",
                    "check_duplicate_function_bodies",
                    "new duplicate function bodies detected; reuse the existing "
                    f"implementation or baseline it deliberately:\n\n{report}",
                )
            )
        else:
            print(
                f"repo guardrails: duplication WARN (not enforcing) -- "
                f"{len(uncovered)} new duplicate pattern(s):\n\n{report}\n",
                file=sys.stderr,
            )

    stale_failure = _failure_from_messages(
        "duplication", "check_duplicate_bodies_stale_baseline", stale
    )
    if stale_failure:
        failures.append(stale_failure)
    return failures


def run_dead_code_group() -> list[GuardFailure]:
    """Dead branches and leaked loop bindings, ratcheted against a baseline.

    Both classes were invisible to every existing gate before this landed:
    ruff (E, F, I, B, UP, and a trial of SIM/RET/PIE/PLR), vulture, mypy, and
    eslint all reported nothing for them. The baseline was seeded empty after
    the 10 detected branches were removed, so any *new* finding is a regression.
    """
    failures: list[GuardFailure] = []
    uncovered = check_dead_branches(repo_root=ROOT)
    stale = check_dead_branch_stale_baseline(repo_root=ROOT)

    if uncovered:
        report = "\n".join(uncovered)
        failures.append(
            GuardFailure(
                "dead-code",
                "check_dead_branches",
                "dead branch or leaked loop binding detected; remove the dead "
                f"code (do not baseline it) :\n\n{report}",
            )
        )

    stale_failure = _failure_from_messages("dead-code", "check_dead_branch_stale_baseline", stale)
    if stale_failure:
        failures.append(stale_failure)
    return failures


GROUP_RUNNERS: dict[str, Callable[[], list[GuardFailure]]] = {
    "docs": run_docs_group,
    "workflow": run_workflow_group,
    "compat": run_compat_group,
    "routes": run_routes_group,
    "frontend": run_frontend_group,
    "repo-root": run_repo_root_group,
    "test-shape": run_test_shape_group,
    "timing": run_timing_group,
    "fixtures": run_fixtures_group,
    "line-budget": run_line_budget_group,
    "loc": run_loc_group,
    "eol": run_eol_group,
    "release": run_release_group,
    "registry": run_registry_group,
    "bundle": run_bundle_group,
    "duplication": run_duplication_group,
    "dead-code": run_dead_code_group,
}


def run_groups(groups: Iterable[str]) -> list[GuardFailure]:
    failures: list[GuardFailure] = []
    for group in groups:
        group_failures = GROUP_RUNNERS[group]()
        if group_failures:
            failures.extend(group_failures)
            continue
        print(f"repo guardrails: {group} passed")
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Baluffo repository policy guardrails.")
    parser.add_argument(
        "--group",
        action="append",
        choices=GROUPS,
        help="Run one guardrail group. Repeat for multiple groups. Defaults to all groups.",
    )
    parser.add_argument(
        "--pending-container-version-gate",
        action="store_true",
        help="Check only the staged commit against the released version instead of the "
        "whole post-bump window. Use from the local pre-commit hook so the commit that "
        "would republish a released tag is blocked before it exists; pre-push and CI "
        "omit this and check the window.",
    )
    args = parser.parse_args(argv)
    global _PENDING_CONTAINER_VERSION_GATE
    if args.pending_container_version_gate:
        _PENDING_CONTAINER_VERSION_GATE = True
    groups = args.group or list(GROUPS)
    failures = run_groups(groups)
    if failures:
        for failure in failures:
            print(f"[{failure.group}] {failure.name}\n{failure.message}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
