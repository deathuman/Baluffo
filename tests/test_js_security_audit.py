from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

from scripts import js_security_audit


def _allowlist(tmp_path: Path, body: str = '{"allowlist": []}') -> Path:
    path = tmp_path / "npm-audit-allowlist.json"
    path.write_text(body, encoding="utf-8")
    return path


def _payload(vulns: dict[str, object]) -> str:
    return json.dumps({"vulnerabilities": vulns, "metadata": {}})


def test_missing_vulnerabilities_block_fails_closed(tmp_path: Path) -> None:
    with pytest.raises(js_security_audit.SecurityAuditConfigError, match="vulnerabilities"):
        js_security_audit.assess_audit_payload({"metadata": {}}, set())


def test_malformed_record_fails_closed() -> None:
    with pytest.raises(js_security_audit.SecurityAuditConfigError, match="malformed"):
        js_security_audit.assess_audit_payload({"vulnerabilities": {"x": ["oops"]}}, set())


def test_severity_floor_skips_below_level() -> None:
    payload = {
        "vulnerabilities": {
            "low-pkg": {"severity": "low", "via": [{"id": "GHSA-low"}]},
        }
    }
    assert js_security_audit.assess_audit_payload(payload, set()) == []


def test_allowlisted_advisory_suppressed() -> None:
    payload = {
        "vulnerabilities": {
            "pkg": {"severity": "high", "via": [{"id": "GHSA-1"}]},
        }
    }
    assert js_security_audit.assess_audit_payload(payload, {"GHSA-1"}) == []


def test_partially_allowlisted_chain_still_fails() -> None:
    """A `via` mixing an accepted id with an unaccepted one must still fail."""
    payload = {
        "vulnerabilities": {
            "pkg": {"severity": "high", "via": [{"id": "GHSA-1"}, {"id": "GHSA-2"}]},
        }
    }
    findings = js_security_audit.assess_audit_payload(payload, {"GHSA-1"})
    assert len(findings) == 1
    assert "GHSA-2" in findings[0]


def test_transitive_effect_without_advisory_id_still_fails() -> None:
    payload = {
        "vulnerabilities": {
            "pkg": {"severity": "moderate", "via": ["chain-cause-pkg"]},
        }
    }
    findings = js_security_audit.assess_audit_payload(payload, set())
    assert findings == [
        "pkg [moderate] advisories: (transitive effect — no advisory id) fixAvailable: no"
    ]


def test_package_acceptance_suppresses_only_id_less_chain_records() -> None:
    """A package acceptance covers chain effects, never a named advisory."""
    payload = {
        "vulnerabilities": {
            "fdir": {"severity": "high", "via": ["picomatch"]},
            "picomatch": {"severity": "high", "via": [{"id": "GHSA-fc5q-39xc-vjpf"}]},
        }
    }
    findings = js_security_audit.assess_audit_payload(
        payload, set(), accepted_packages={"fdir", "picomatch"}
    )
    assert findings == ["picomatch [high] advisories: GHSA-fc5q-39xc-vjpf fixAvailable: no"]


def test_unused_acceptances_flags_a_clean_payload() -> None:
    assert js_security_audit.unused_acceptances({"vulnerabilities": {}}, {"GHSA-1"}, {"fdir"}) == [
        "allowlist advisory GHSA-1",
        "package_allowlist entry fdir",
    ]


def test_unused_acceptances_keeps_only_what_the_audit_still_reports() -> None:
    payload = {
        "vulnerabilities": {
            "picomatch": {"severity": "high", "via": [{"id": "GHSA-live"}]},
            "fdir": {"severity": "high", "via": ["picomatch"]},
        }
    }
    assert js_security_audit.unused_acceptances(
        payload, {"GHSA-live", "GHSA-dead"}, {"fdir", "knip"}
    ) == ["allowlist advisory GHSA-dead", "package_allowlist entry knip"]


def test_unused_acceptances_keeps_a_below_floor_advisory_that_still_exists() -> None:
    """Liveness is about the advisory existing, not the run's severity floor."""
    payload = {"vulnerabilities": {"low-pkg": {"severity": "low", "via": [{"id": "GHSA-low"}]}}}
    assert js_security_audit.unused_acceptances(payload, {"GHSA-low"}) == []


def test_package_acceptance_is_not_live_for_a_named_advisory() -> None:
    """A package acceptance covers only id-less chain records, so it is stale here."""
    payload = {"vulnerabilities": {"picomatch": {"severity": "high", "via": [{"id": "GHSA-1"}]}}}
    assert js_security_audit.unused_acceptances(payload, set(), {"picomatch"}) == [
        "package_allowlist entry picomatch"
    ]


def test_fix_available_rendering_variants() -> None:
    payload = {
        "vulnerabilities": {
            "a": {"severity": "high", "via": [{"id": "GHSA-a"}], "fixAvailable": True},
            "b": {
                "severity": "high",
                "via": [{"id": "GHSA-b"}],
                "fixAvailable": {"name": "knip", "version": "1.9.0"},
            },
            "c": {"severity": "high", "via": [{"id": "GHSA-c"}], "fixAvailable": False},
        }
    }
    findings = js_security_audit.assess_audit_payload(payload, set())
    assert "fixAvailable: yes" in findings[0]
    assert "fixAvailable: yes (knip@1.9.0)" in findings[1]
    assert "fixAvailable: no" in findings[2]


def test_advisory_id_falls_back_to_url_tail_when_id_missing() -> None:
    """npm omits `id` on some advisory records (observed: cross-spawn 7.0.3 ReDoS
    reports only a `url` ending in the GHSA id). The fallback keeps such findings
    allowlistable by their documented id — found by the 2026-09-16 red-team drill."""
    payload = {
        "vulnerabilities": {
            "cross-spawn": {
                "severity": "high",
                "via": [
                    {
                        "source": 1099,
                        "name": "cross-spawn",
                        "url": "https://github.com/advisories/GHSA-3xgq-45jj-v275",
                        "severity": "high",
                        "range": "<7.0.5",
                    }
                ],
            }
        }
    }
    findings = js_security_audit.assess_audit_payload(payload, set())
    assert len(findings) == 1
    assert "GHSA-3xgq-45jj-v275" in findings[0]
    assert "no advisory id" not in findings[0]


def test_url_fallback_ignores_non_advisory_urls() -> None:
    payload = {
        "vulnerabilities": {
            "pkg": {
                "severity": "moderate",
                "via": [{"source": 1, "name": "pkg", "url": "https://example.com/not-an-advisory"}],
            }
        }
    }
    findings = js_security_audit.assess_audit_payload(payload, set())
    assert findings == [
        "pkg [moderate] advisories: (transitive effect — no advisory id) fixAvailable: no"
    ]


def test_unknown_severity_is_reported_not_dropped() -> None:
    payload = {"vulnerabilities": {"pkg": {"severity": "weird", "via": [{"id": "GHSA-x"}]}}}
    findings = js_security_audit.assess_audit_payload(payload, set())
    assert findings == ["pkg [unknown] advisories: GHSA-x fixAvailable: no"]


def test_run_audit_finds_vulnerability(tmp_path: Path, monkeypatch) -> None:
    report = tmp_path / ".tmp" / "security" / "npm-audit.json"
    allowlist = _allowlist(tmp_path)
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "package-lock.json")
    monkeypatch.setattr(js_security_audit, "REPORT_PATH", report)
    monkeypatch.setattr(js_security_audit, "ALLOWLIST_PATH", allowlist)
    monkeypatch.setattr(js_security_audit, "npm_executable", lambda: "npm-fake")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")

    stdout = _payload({"pkg": {"severity": "high", "via": [{"id": "GHSA-1"}]}})

    def fake_run(command, cwd, capture_output, check, text, encoding):  # noqa: ANN001
        return subprocess.CompletedProcess(command, 1, stdout=stdout, stderr="")

    monkeypatch.setattr(js_security_audit.subprocess, "run", fake_run)

    assert js_security_audit.run_audit() == 1
    assert json.loads(report.read_text(encoding="utf-8"))["vulnerabilities"]


def test_run_audit_clean_tree_exits_zero(tmp_path: Path, monkeypatch) -> None:
    report = tmp_path / ".tmp" / "security" / "npm-audit.json"
    allowlist = _allowlist(tmp_path)
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "package-lock.json")
    monkeypatch.setattr(js_security_audit, "REPORT_PATH", report)
    monkeypatch.setattr(js_security_audit, "ALLOWLIST_PATH", allowlist)
    monkeypatch.setattr(js_security_audit, "npm_executable", lambda: "npm-fake")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")

    def fake_run(command, cwd, capture_output, check, text, encoding):  # noqa: ANN001
        return subprocess.CompletedProcess(command, 0, stdout=_payload({}), stderr="")

    monkeypatch.setattr(js_security_audit.subprocess, "run", fake_run)

    assert js_security_audit.run_audit() == 0
    assert report.is_file()


def test_run_audit_reads_package_acceptances(tmp_path: Path, monkeypatch) -> None:
    report = tmp_path / ".tmp" / "security" / "npm-audit.json"
    allowlist = _allowlist(
        tmp_path,
        json.dumps(
            {
                "allowlist": [],
                "package_allowlist": [
                    {
                        "package": "fdir",
                        "reason": "Chain effect of a dev-only advisory.",
                        "owner": "@deathuman",
                        "review_by": "2099-01-01",
                    }
                ],
            }
        ),
    )
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "package-lock.json")
    monkeypatch.setattr(js_security_audit, "REPORT_PATH", report)
    monkeypatch.setattr(js_security_audit, "ALLOWLIST_PATH", allowlist)
    monkeypatch.setattr(js_security_audit, "npm_executable", lambda: "npm-fake")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")

    stdout = _payload({"fdir": {"severity": "high", "via": ["picomatch"]}})

    def fake_run(command, cwd, capture_output, check, text, encoding):  # noqa: ANN001
        return subprocess.CompletedProcess(command, 1, stdout=stdout, stderr="")

    monkeypatch.setattr(js_security_audit.subprocess, "run", fake_run)

    assert js_security_audit.run_audit() == 0


def _dead_acceptances() -> dict[str, object]:
    """An allowlist whose advisory and chain package the audit no longer reports."""
    return {
        "allowlist": [
            {
                "id": "GHSA-dead",
                "package": "picomatch",
                "reason": "No longer reported.",
                "owner": "@deathuman",
                "review_by": "2099-01-01",
            }
        ],
        "package_allowlist": [
            {
                "package": "fdir",
                "reason": "No longer reported.",
                "owner": "@deathuman",
                "review_by": "2099-01-01",
            }
        ],
    }


def _run_audit_with(
    tmp_path: Path, monkeypatch, allowlist_body: dict[str, object], audit_stdout: str
) -> int:
    """Run the gate against a fake npm payload and an isolated allowlist."""
    report = tmp_path / ".tmp" / "security" / "npm-audit.json"
    allowlist = _allowlist(tmp_path, json.dumps(allowlist_body))
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "package-lock.json")
    monkeypatch.setattr(js_security_audit, "REPORT_PATH", report)
    monkeypatch.setattr(js_security_audit, "ALLOWLIST_PATH", allowlist)
    monkeypatch.setattr(js_security_audit, "npm_executable", lambda: "npm-fake")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")

    def fake_run(command, cwd, capture_output, check, text, encoding):  # noqa: ANN001
        return subprocess.CompletedProcess(command, 1, stdout=audit_stdout, stderr="")

    monkeypatch.setattr(js_security_audit.subprocess, "run", fake_run)
    return js_security_audit.run_audit()


def test_run_audit_fails_when_an_acceptance_is_stale(tmp_path: Path, monkeypatch, capsys) -> None:
    assert _run_audit_with(tmp_path, monkeypatch, _dead_acceptances(), _payload({})) == 1
    output = capsys.readouterr().out
    assert "2 allowlist acceptance(s) no longer appear" in output
    assert "allowlist advisory GHSA-dead" in output
    assert "package_allowlist entry fdir" in output


def test_run_audit_reports_findings_and_stale_acceptances_together(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    findings = _payload({"pkg": {"severity": "high", "via": [{"id": "GHSA-live"}]}})

    assert _run_audit_with(tmp_path, monkeypatch, _dead_acceptances(), findings) == 1
    output = capsys.readouterr().out
    # One run can carry both problems; neither may mask the other.
    assert "1 finding(s) at or above moderate" in output
    assert "2 allowlist acceptance(s) no longer appear" in output


def test_run_audit_non_json_output_fails_closed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "package-lock.json")
    monkeypatch.setattr(js_security_audit, "ALLOWLIST_PATH", _allowlist(tmp_path))
    monkeypatch.setattr(js_security_audit, "npm_executable", lambda: "npm-fake")
    (tmp_path / "package-lock.json").write_text("{}", encoding="utf-8")

    def fake_run(command, cwd, capture_output, check, text, encoding):  # noqa: ANN001
        return subprocess.CompletedProcess(command, 254, stdout="", stderr="ELOCK lost")

    monkeypatch.setattr(js_security_audit.subprocess, "run", fake_run)

    with pytest.raises(js_security_audit.SecurityAuditConfigError, match="ELOCK"):
        js_security_audit.run_audit()


def test_missing_lockfile_fails_closed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(js_security_audit, "LOCKFILE", tmp_path / "missing-lock.json")
    with pytest.raises(js_security_audit.SecurityAuditConfigError, match="Missing"):
        js_security_audit.run_audit()


def test_committed_security_inputs_close_the_js_lane(repo_root: Path) -> None:
    package = json.loads((repo_root / "package.json").read_text(encoding="utf-8"))
    dependabot = (repo_root / ".github" / "dependabot.yml").read_text(encoding="utf-8")
    lint_workflow = (repo_root / ".github" / "workflows" / "lint.yml").read_text(encoding="utf-8")

    assert package["scripts"]["security:js"] == "python scripts/js_security_audit.py"
    # Do not pin the committed acceptance list here: the gate owns liveness and
    # fails an acceptance whose advisory or chain package the audit no longer
    # reports, so pruning is a one-file change. Loading both lists still proves
    # every committed entry is well-formed, owned, and unexpired.
    js_security_audit.load_allowlist(js_security_audit.ALLOWLIST_PATH)
    js_security_audit.load_package_allowlist(js_security_audit.ALLOWLIST_PATH)
    assert 'package-ecosystem: "npm"' in dependabot
    assert "npm run security:js" in lint_workflow
    # npm audit exits nonzero on findings; the gate must read the JSON payload
    # rather than trusting the exit code (severity floor + allowlist live here).
    assert "the gate decides from the" in (
        repo_root / "scripts" / "js_security_audit.py"
    ).read_text(encoding="utf-8")
