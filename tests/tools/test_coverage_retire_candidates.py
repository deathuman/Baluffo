"""Candidate cleanup: a worksheet selects zero-output rows, and the probe decides.

Candidate mode used to file every 404 root as `site_gone_or_moved`, a classification
nothing had observed. These tests pin the honest evidence now required: the board root
*and* the page the fetcher reads must both be gone, so a root 404 behind a live page
retires nothing.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "coverage_retire_candidates", _ROOT / "tools" / "coverage_retire.py"
)
assert _spec and _spec.loader
retire: ModuleType = importlib.util.module_from_spec(_spec)
sys.modules["coverage_retire_candidates"] = retire
_spec.loader.exec_module(retire)


def test_candidate_input_reads_only_retirable_zero_buckets() -> None:
    payload = {
        "buckets": {
            "shared_zero": [{"sourceUrl": "https://dead.example/jobs"}],
            "umbrel_only_zero": [{"sourceUrl": "https://dead.example/other"}],
            "desktop_only_zero": [{"sourceUrl": "https://desktop-only.example/jobs"}],
            "preserve_output": [{"sourceUrl": "https://kept.example/jobs"}],
        }
    }
    assert retire.extract_candidate_sources(payload) == [
        {"source_url": "https://dead.example/jobs", "name": "", "reason": ""},
        {"source_url": "https://dead.example/other", "name": "", "reason": ""},
    ]


def test_build_plan_candidate_mode_uses_the_probe_not_the_report_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report_path = tmp_path / "report.json"
    registry_path = tmp_path / "registry.json"
    candidates_path = tmp_path / "candidates.json"
    report_path.write_text(json.dumps({"sources": []}), encoding="utf-8")
    registry_path.write_text(
        json.dumps(
            [
                {"id": "static:listing_url:https://dead.example/jobs", "adapter": "static"},
                {"id": "static:listing_url:https://alive.example/jobs", "adapter": "static"},
            ]
        ),
        encoding="utf-8",
    )
    candidates_path.write_text(
        json.dumps(
            {
                "buckets": {
                    "umbrel_only_zero": [
                        {"sourceUrl": "https://dead.example/jobs", "failureBucket": "site_changed"},
                        {
                            "sourceUrl": "https://alive.example/jobs",
                            "failureBucket": "needs_review",
                        },
                    ],
                    "preserve_output": [{"sourceUrl": "https://dead.example/jobs", "keptCount": 0}],
                }
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(
        retire, "_control_probe", lambda **_: {"ok": True, "root": "control", "probe": {}}
    )

    def _root(source_url: str, *, timeout: float, allow_unreachable: bool = True):
        assert allow_unreachable is False
        if source_url == "https://dead.example/jobs":
            return True, {
                "ok": False,
                "status": 404,
                "final_url": "https://dead.example/",
                "checked": "https://dead.example/",
            }
        return False, {"terminal": False, "status": 200}

    def _page(source_url: str, *, timeout: float):
        return {"ok": False, "status": 404, "final_url": source_url, "error": "HTTP 404"}

    monkeypatch.setattr(retire, "root_is_terminal", _root)
    monkeypatch.setattr(retire, "probe_root", _page)

    plan = retire.build_plan(report_path, registry_path, timeout=1, candidates_path=candidates_path)
    assert plan["candidates"] == 2
    assert [item["row"]["id"] for item in plan["retired"]] == [
        "static:listing_url:https://dead.example/jobs"
    ]
    assert plan["control"]["ok"] is True
    assert plan["retired"][0]["classification"] == "board_not_found"
    assert [endpoint["status"] for endpoint in plan["retired"][0]["probe"]["endpoints"]] == [
        404,
        404,
    ]


def test_candidate_mode_does_not_retire_when_the_page_still_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Root 404 with a live page is a wrong probe path, not a dead board."""
    report_path = tmp_path / "report.json"
    registry_path = tmp_path / "registry.json"
    candidates_path = tmp_path / "candidates.json"
    report_path.write_text(json.dumps({"sources": []}), encoding="utf-8")
    registry_path.write_text(
        json.dumps([{"id": "static:listing_url:https://dead.example/jobs", "adapter": "static"}]),
        encoding="utf-8",
    )
    candidates_path.write_text(
        json.dumps({"buckets": {"shared_zero": [{"sourceUrl": "https://dead.example/jobs"}]}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        retire, "_control_probe", lambda **_: {"ok": True, "root": "control", "probe": {}}
    )
    monkeypatch.setattr(
        retire,
        "root_is_terminal",
        lambda source_url, **_: (
            True,
            {"ok": False, "status": 404, "final_url": source_url, "checked": source_url},
        ),
    )
    monkeypatch.setattr(
        retire,
        "probe_root",
        lambda source_url, **_: {"ok": True, "status": 200, "final_url": source_url},
    )

    plan = retire.build_plan(report_path, registry_path, timeout=1, candidates_path=candidates_path)

    assert plan["retired"] == []
    assert plan["skipped"] == [
        {"source_url": "https://dead.example/jobs", "why": "board root or page still answers"}
    ]


def test_build_plan_retires_only_the_terminal_matched_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = {
        "sources": [
            {
                "error": "Unsafe static redirect from https://www.exozet.com to https://www.endava.com"
            },
            {
                "error": "Unsafe static redirect from https://www.bungie.net to https://careers.bungie.com"
            },
        ]
    }
    registry = [
        {"id": "static:listing_url:https://www.exozet.com", "adapter": "static"},
        {"id": "static:listing_url:https://www.bungie.net/jobs", "adapter": "static"},
    ]
    report_path = tmp_path / "report.json"
    registry_path = tmp_path / "registry.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    registry_path.write_text(json.dumps(registry), encoding="utf-8")

    monkeypatch.setattr(
        retire, "_control_probe", lambda **_: {"ok": True, "root": "control", "probe": {}}
    )
    monkeypatch.setattr(
        retire, "root_is_terminal", lambda source_url, **_: (True, {"terminal": True})
    )

    plan = retire.build_plan(report_path, registry_path, timeout=1)
    assert [item["row"]["id"] for item in plan["retired"]] == [
        "static:listing_url:https://www.exozet.com"
    ]
    assert plan["control"]["ok"] is True
    prepared = retire.prepare_retirements(plan)
    assert prepared[0]["registryState"] == "rejected"
