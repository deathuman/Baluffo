from __future__ import annotations

import json
from pathlib import Path

import pytest

from tools import container_registry_routes as routes
from tools import phase1_route_truth_check as check


def _rows() -> list[dict[str, str]]:
    rows = [
        {
            "id": "lever:account:quanticdream",
            "adapter": "lever",
            "tenant": "quanticdream",
            "board_url": "https://jobs.eu.lever.co/quanticdream",
            "api_url": "https://api.eu.lever.co/v0/postings/quanticdream?mode=json",
        },
        {
            "id": "teamtailor:listing_url:https://careers.codewizards.io/jobs",
            "adapter": "teamtailor",
            "tenant": "codewizards",
            "board_url": "https://careers.codewizards.io/jobs",
            "listing_url": "https://careers.codewizards.io/jobs",
        },
        {
            "id": "teamtailor:listing_url:https://careers.fingersoft.com/jobs",
            "adapter": "teamtailor",
            "tenant": "fingersoft",
            "board_url": "https://careers.fingersoft.com/jobs",
            "listing_url": "https://careers.fingersoft.com/jobs",
        },
    ]
    rows.extend(
        {
            "id": f"workable:account:studio-{index}",
            "adapter": "workable",
            "tenant": f"studio-{index}",
            "board_url": f"https://apply.workable.com/studio-{index}",
            "api_url": f"https://apply.workable.com/api/v1/widget/accounts/studio-{index}",
        }
        for index in range(10)
    )
    return rows


def _write_plan(tmp_path: Path, rows: list[dict[str, str]] | None = None) -> Path:
    path = tmp_path / "proposed.json"
    planned = _rows() if rows is None else rows
    path.write_text(
        json.dumps({"rows": planned, "buckets": {"register": planned}}), encoding="utf-8"
    )
    return path


def test_version_gate_reads_the_shared_fix_version() -> None:
    fix = routes.MANUAL_ADD_FIX_VERSION
    assert check.DEFAULT_IMAGE.endswith(f":{fix}")
    assert check.version_at_least is routes.version_at_least
    assert check.version_at_least(fix, fix)
    assert not check.version_at_least("0.3.079", fix)


def test_cli_defaults_read_the_shared_fix_version() -> None:
    """The default that decides pass or refuse must come from the same constant."""
    parser = check.build_parser()
    assert parser.get_default("min_version") == routes.MANUAL_ADD_FIX_VERSION
    assert parser.get_default("image") == check.DEFAULT_IMAGE


def test_load_plan_finds_the_three_route_truth_rows(tmp_path: Path) -> None:
    result = check.load_plan(_write_plan(tmp_path))[1]

    assert result["ok"], result
    assert result["rows"] == 13
    assert set(result["flagged"]) == check.EXPECTED_ROUTE_TRUTH_IDS


def test_load_plan_rejects_a_plan_without_thirteen_rows(tmp_path: Path) -> None:
    result = check.load_plan(_write_plan(tmp_path, _rows()[:12]))[1]

    assert not result["ok"]
    assert any("12 register rows" in problem for problem in result["problems"])


def test_probes_reject_the_0_3_078_manual_add_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route_probes, _ = check.load_plan(_write_plan(tmp_path))
    probes = [*route_probes, *check.CONTROL_PROBES]
    responses = {
        "https://jobs.eu.lever.co/quanticdream": (
            "lever:account:quanticdream",
            {
                "adapter": "lever",
                "account": "quanticdream",
                "api_url": "https://api.lever.co/v0/postings/quanticdream?mode=json",
            },
        ),
        "https://jobs.lever.co/playco": (
            "lever:account:playco",
            {
                "adapter": "lever",
                "account": "playco",
                "api_url": "https://api.lever.co/v0/postings/playco?mode=json",
            },
        ),
        "https://codewizards.teamtailor.com/jobs": (
            "teamtailor:listing_url:https://codewizards.teamtailor.com/jobs",
            {
                "adapter": "teamtailor",
                "tenant": "codewizards",
                "listing_url": "https://codewizards.teamtailor.com/jobs",
            },
        ),
        "https://careers.codewizards.io/jobs": (
            "static:listing_url:https://careers.codewizards.io/jobs",
            {
                "adapter": "static",
                "listing_url": "https://careers.codewizards.io/jobs",
            },
        ),
        "https://careers.fingersoft.com/jobs": (
            "static:listing_url:https://fingersoft.com/jobs/",
            {
                "adapter": "static",
                "listing_url": "https://fingersoft.com/jobs/",
            },
        ),
    }

    def fake_http(url: str, *, payload: dict[str, str], timeout: int) -> dict[str, object]:
        requested = str((payload or {}).get("url") or "")
        source_id, source = responses[requested]
        return {"status": "added", "sourceId": source_id, "source": source}

    monkeypatch.setattr(check, "_http_json", fake_http)

    results = check.run_probes("http://test", probes)
    by_id = {probe["expectedId"]: probe for probe in results}

    eu = by_id["lever:account:quanticdream"]
    assert eu["ok"] is False
    assert any("api.eu.lever.co" in problem for problem in eu["problems"])
    assert by_id["lever:account:playco"]["ok"] is True
    canonical = by_id["teamtailor:listing_url:https://codewizards.teamtailor.com/jobs"]
    assert canonical["ok"] is True
    custom = by_id["teamtailor:listing_url:https://careers.codewizards.io/jobs"]
    assert custom["ok"] is False
    assert any("sourceId" in problem for problem in custom["problems"])
    assert any("static != teamtailor" in problem for problem in custom["problems"])
    fingersoft = by_id["teamtailor:listing_url:https://careers.fingersoft.com/jobs"]
    assert fingersoft["ok"] is False
    assert any("sourceId" in problem for problem in fingersoft["problems"])


def test_probes_accept_a_correct_custom_url(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    route_probes, _ = check.load_plan(_write_plan(tmp_path))
    custom = next(
        probe for probe in route_probes if probe.url == "https://careers.codewizards.io/jobs"
    )

    def fake_http(url: str, *, payload: dict[str, str], timeout: int) -> dict[str, object]:
        return {
            "status": "duplicate",
            "sourceId": custom.expected_id,
            "source": {
                "adapter": "teamtailor",
                "tenant": "codewizards",
                "listing_url": "https://careers.codewizards.io/jobs",
            },
        }

    monkeypatch.setattr(check, "_http_json", fake_http)

    results = check.run_probes("http://test", [custom])

    assert results[0]["ok"], results[0]


def test_probes_reject_a_wrong_source_id(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    route_probes, _ = check.load_plan(_write_plan(tmp_path))
    eu = next(probe for probe in route_probes if probe.expected_id == "lever:account:quanticdream")

    def fake_http(url: str, *, payload: dict[str, str], timeout: int) -> dict[str, object]:
        return {
            "status": "added",
            "sourceId": "wrong:id",
            "source": {
                "adapter": "lever",
                "account": "quanticdream",
                "api_url": "https://api.eu.lever.co/v0/postings/quanticdream?mode=json",
            },
        }

    monkeypatch.setattr(check, "_http_json", fake_http)

    results = check.run_probes("http://test", [eu])

    assert results[0]["ok"] is False
    assert any("sourceId" in problem for problem in results[0]["problems"])


def test_probes_reject_a_tombstoned_manual_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    probe = check.CONTROL_PROBES[0]

    def fake_http(url: str, *, payload: dict[str, str], timeout: int) -> dict[str, object]:
        return {
            "status": "tombstoned",
            "sourceId": probe.expected_id,
            "source": {
                "adapter": "lever",
                "account": "playco",
                "api_url": "https://api.lever.co/v0/postings/playco?mode=json",
            },
        }

    monkeypatch.setattr(check, "_http_json", fake_http)

    results = check.run_probes("http://test", [probe])

    assert results[0]["ok"] is False
    assert any("tombstoned" in problem for problem in results[0]["problems"])
