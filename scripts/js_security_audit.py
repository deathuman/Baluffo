"""Run the Baluffo JavaScript (npm) dependency security audit.

Mirrors ``scripts/security_audit.py`` (the pip lane): ``npm audit --json`` runs
against the committed ``package-lock.json`` (dev transitives included — the
js-yaml/smol-toml/@humanfs advisories all rode tooling chains), findings at or
above the severity floor fail the gate unless their advisory ids are recorded
in the expiry-enforced allowlist (``tools/security/npm-audit-allowlist.json``),
and every run writes a JSON report to ``.tmp/security/npm-audit.json``.

Chain-effect records carry no advisory id at all (``via`` holds only parent
package names), so those are accepted by package name in the same file's
``package_allowlist`` array under the same reason/owner/expiry discipline. That
array is consulted only for records with no advisory id, so it cannot hide a
named advisory.

An acceptance whose advisory or chain package no longer appears anywhere in the
live payload fails the lane too, so the file cannot accumulate dead entries
between review dates: a pruned advisory is removed, not left to sit until
``review_by``.

The gate fails closed: a missing npm, an unparsable report, or malformed
advisory data exits 2 rather than passing the lane. Findings, or a stale
acceptance, exit 1; a clean tree with no acceptances exits 0. Wired into CI
on PRs and main pushes via ``lint.yml``
(``npm run security:js``), and the ``.github/dependabot.yml`` ecosystem
registration makes Dependabot scan PR manifests and open update PRs so new
advisories surface at review time instead of only on release pushes.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    # Direct `python scripts/js_security_audit.py` runs put scripts/ on sys.path,
    # not the repo root; bootstrap it so the pip-lane config reuse imports.
    sys.path.insert(0, str(ROOT))

from scripts.security_audit import (  # noqa: E402
    SecurityAuditConfigError,
    load_allowlist,
    load_package_allowlist,
)

LOCKFILE = ROOT / "package-lock.json"
ALLOWLIST_PATH = ROOT / "tools" / "security" / "npm-audit-allowlist.json"
REPORT_PATH = ROOT / ".tmp" / "security" / "npm-audit.json"

_SEVERITY_ORDER = {"low": 0, "moderate": 1, "high": 2, "critical": 3}
DEFAULT_AUDIT_LEVEL = "moderate"


def npm_executable() -> str:
    """Resolve npm for subprocess use (Windows needs the .cmd path)."""
    resolved = shutil.which("npm.cmd") or shutil.which("npm")
    if not resolved:
        raise SecurityAuditConfigError(
            "npm is not on PATH. Install Node.js (pinned at 25.8.0 across CI "
            "workflows) to run the JavaScript dependency security audit."
        )
    return resolved


def build_npm_audit_command(npm: str) -> list[str]:
    return [npm, "audit", "--json"]


def _advisory_ids(via: object) -> list[str]:
    """Advisory ids from an npm-audit ``via`` list (string entries are chain causes).

    npm omits ``id`` on some advisory records and carries the identifier only in
    ``url`` (observed live: cross-spawn 7.0.3 ReDoS reports ``url`` ending in
    ``GHSA-3xgq-45jj-v275`` with no ``id`` key). Without the URL fallback such a
    finding can never be allowlisted by its GHSA id — the documented acceptance
    remedy dead-ends (found by the 2026-09-16 red-team drill).
    """
    ids: list[str] = []
    seen: set[str] = set()
    if isinstance(via, list):
        for entry in via:
            if not isinstance(entry, dict):
                continue
            advisory_id = str(entry.get("id") or "").strip()
            if not advisory_id:
                tail = str(entry.get("url") or "").rstrip("/").rsplit("/", 1)[-1]
                if tail.upper().startswith(("GHSA-", "PYSEC-")):
                    advisory_id = tail
            if advisory_id and advisory_id not in seen:
                seen.add(advisory_id)
                ids.append(advisory_id)
    return ids


def _fix_text(fix_available: object) -> str:
    if fix_available is True:
        return "yes"
    if isinstance(fix_available, dict):
        return f"yes ({fix_available.get('name')}@{fix_available.get('version')})"
    if fix_available is False or fix_available is None:
        return "no"
    return str(fix_available)


def _vulnerability_records(payload: object) -> list[tuple[str, dict[str, object], list[str]]]:
    """Every vulnerability record with its advisory ids, validating the payload."""
    if not isinstance(payload, dict):
        raise SecurityAuditConfigError("npm audit JSON output was not an object.")
    vulnerabilities = payload.get("vulnerabilities")
    if vulnerabilities is None:
        raise SecurityAuditConfigError("npm audit JSON output is missing `vulnerabilities`.")

    records: list[tuple[str, dict[str, object], list[str]]] = []
    for name, record in sorted(vulnerabilities.items()):
        if not isinstance(record, dict):
            raise SecurityAuditConfigError(f"Vulnerability record for {name!r} is malformed.")
        records.append((name, record, _advisory_ids(record.get("via"))))
    return records


def _active_records(
    payload: object, audit_level: str
) -> list[tuple[str, dict[str, object], list[str]]]:
    """Vulnerability records at or above the severity floor, with their advisory ids."""
    floor_rank = _SEVERITY_ORDER[audit_level]
    return [
        entry
        for entry in _vulnerability_records(payload)
        if (rank := _SEVERITY_ORDER.get(str(entry[1].get("severity") or ""))) is None
        or rank >= floor_rank
    ]


def assess_audit_payload(
    payload: object,
    allowlisted: set[str],
    audit_level: str = DEFAULT_AUDIT_LEVEL,
    accepted_packages: set[str] | None = None,
) -> list[str]:
    """Return human-readable findings that survive allowlist and severity floor.

    ``accepted_packages`` suppresses only records whose ``via`` yields no advisory
    id (chain effects); a named advisory still has to be accepted by its id.
    """
    accepted = accepted_packages or set()
    findings: list[str] = []
    for name, record, advisory_ids in _active_records(payload, audit_level):
        if advisory_ids:
            if not [advisory for advisory in advisory_ids if advisory not in allowlisted]:
                continue
        elif name in accepted:
            continue
        severity = str(record.get("severity") or "")
        severity_label = severity if severity in _SEVERITY_ORDER else "unknown"
        advisories_label = (
            ", ".join(advisory_ids) if advisory_ids else "(transitive effect — no advisory id)"
        )
        findings.append(
            f"{name} [{severity_label}] advisories: {advisories_label} "
            f"fixAvailable: {_fix_text(record.get('fixAvailable'))}"
        )
    return findings


def unused_acceptances(
    payload: object,
    allowlisted: set[str],
    accepted_packages: set[str] | None = None,
) -> list[str]:
    """Return acceptances whose advisory or chain package the audit no longer reports.

    An advisory id is live while any record still carries it; a package acceptance
    is live while any record has no advisory id and names that package. Liveness is
    judged against the whole payload, not the run's severity floor: an entry is
    dead only once the audit stopped reporting what it names, so raising or
    lowering the floor never demands pruning a still-valid acceptance. The caller
    fails the lane so the file gets pruned instead of waiting for the review date.
    """
    accepted = accepted_packages or set()
    live_ids: set[str] = set()
    live_packages: set[str] = set()
    for name, _record, advisory_ids in _vulnerability_records(payload):
        if advisory_ids:
            live_ids.update(advisory_ids)
        else:
            live_packages.add(name)
    return [
        *(f"allowlist advisory {advisory_id}" for advisory_id in sorted(allowlisted - live_ids)),
        *(f"package_allowlist entry {package}" for package in sorted(accepted - live_packages)),
    ]


def _report_failures(findings: list[str], stale: list[str], audit_level: str) -> None:
    """Print every failure and its one remedy, grouped by kind."""
    if findings:
        print(
            f"npm dependency security audit FAILED: {len(findings)} finding(s) "
            f"at or above {audit_level}:"
        )
        for finding in findings:
            print(f"  - {finding}")
        print(
            "Accept knowingly via tools/security/npm-audit-allowlist.json: "
            "`allowlist` (id/package/reason/owner/review_by) for named advisories, "
            "`package_allowlist` (package/reason/owner/review_by) for id-less chain records."
        )
    if stale:
        print(
            f"npm dependency security audit FAILED: {len(stale)} allowlist "
            "acceptance(s) no longer appear in the npm audit payload:"
        )
        for entry in stale:
            print(f"  - {entry}")
        print(
            "Prune them from tools/security/npm-audit-allowlist.json: a clean "
            "audit needs no acceptances, and an entry that matches nothing only "
            "hides the next advisory behind a dead line."
        )


def run_audit(audit_level: str = DEFAULT_AUDIT_LEVEL) -> int:
    if not LOCKFILE.is_file():
        raise SecurityAuditConfigError(f"Missing {LOCKFILE}.")

    allowlisted = set(load_allowlist(ALLOWLIST_PATH))
    accepted_packages = set(load_package_allowlist(ALLOWLIST_PATH))
    npm = npm_executable()
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    command = build_npm_audit_command(npm)
    completed = subprocess.run(  # noqa: S603
        command,
        cwd=ROOT,
        capture_output=True,
        check=False,
        text=True,
        encoding="utf-8",
    )
    # npm exits nonzero when it finds vulnerabilities; the gate decides from the
    # JSON payload instead so the severity floor and allowlist stay in one place.
    try:
        payload = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        detail = (completed.stderr or completed.stdout or "").strip()[:400]
        raise SecurityAuditConfigError(
            f"npm audit did not return JSON (exit {completed.returncode}): {detail}"
        ) from exc

    REPORT_PATH.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    findings = assess_audit_payload(payload, allowlisted, audit_level, accepted_packages)
    stale = unused_acceptances(payload, allowlisted, accepted_packages)
    if findings or stale:
        _report_failures(findings, stale, audit_level)
        print(f"Full npm audit JSON report: {REPORT_PATH.relative_to(ROOT).as_posix()}")
        return 1
    print(
        f"npm dependency security audit passed (floor {audit_level}, "
        f"allowlisted {len(allowlisted)} advisory id(s), "
        f"{len(accepted_packages)} package acceptance(s))."
    )
    print(f"npm audit JSON report: {REPORT_PATH.relative_to(ROOT).as_posix()}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Baluffo JavaScript (npm) dependency security audit."
    )
    parser.add_argument(
        "--audit-level",
        choices=sorted(_SEVERITY_ORDER),
        default=DEFAULT_AUDIT_LEVEL,
        help="Fail on advisories at or above this severity (default: moderate).",
    )
    args = parser.parse_args(argv)

    try:
        return run_audit(args.audit_level)
    except SecurityAuditConfigError as exc:
        print(f"security audit configuration error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
