"""The JSON-authority client refuses a route it did not plan.

The slice writes through ``/sources/manual`` and ``/registry/approve``. These
tests pin the two gates that stop a false green: the route the container
inferred must match the planned route, and the read-back must match the
expected counts.
"""

from __future__ import annotations

import pytest

from tools import container_registry_routes as routes
from tools import container_registry_slice as client

LEVER_ID = "lever:account:quanticdream"
PLAYCO_ID = "lever:account:playco"
OLD_ID = "old:source"
LEVER_EU = {
    "adapter": "lever",
    "tenant": "quanticdream",
    "api_url": "https://api.eu.lever.co/v0/postings/quanticdream?mode=json",
    "board_url": "https://jobs.eu.lever.co/quanticdream",
}
LEVER_US = "https://api.lever.co/v0/postings/quanticdream?mode=json"
PLAYCO = {
    "adapter": "lever",
    "tenant": "playco",
    "api_url": "https://api.lever.co/v0/postings/playco?mode=json",
    "board_url": "https://jobs.lever.co/playco",
}
TEAMTAILOR_ID = "teamtailor:listing_url:https://careers.codewizards.io/jobs"
TEAMTAILOR = {
    "adapter": "teamtailor",
    "tenant": "codewizards",
    "listing_url": "https://careers.codewizards.io/jobs",
    "board_url": "https://careers.codewizards.io/jobs",
}
ASHBY_BOARD_ID = "ashby:board_url:https://jobs.ashbyhq.com/weekend"
ASHBY_API_ID = "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/weekend"
ASHBY = {
    "adapter": "ashby",
    "tenant": "weekend",
    "api_url": "https://api.ashbyhq.com/posting-api/job-board/weekend",
    "board_url": "https://jobs.ashbyhq.com/weekend",
}


def _snap(active_rows: list[dict], *, active: int = 1, served_active: int | None = None) -> dict:
    return {
        "summary": {
            "activeCount": active,
            "pendingCount": 0,
            "rejectedCount": 0,
            "stateHash": "a" * 64,
            "summaryExact": True,
        },
        "appVersion": "0.3.077",
        "served": {
            "active": active if served_active is None else served_active,
            "pending": 0,
            "rejected": 0,
        },
        "table": {"active": active_rows, "pending": [], "rejected": []},
        "conflicts": [],
    }


def _slice(*rows: dict) -> dict:
    return {"rows": list(rows)}


def _source(
    source_id: str = LEVER_ID,
    *,
    tenant: str = "quanticdream",
    api_url: str = LEVER_EU["api_url"],
) -> dict:
    return {"id": source_id, "adapter": "lever", "tenant": tenant, "api_url": api_url}


def _manual(
    status: str,
    source_id: str = LEVER_ID,
    *,
    api_url: str = LEVER_EU["api_url"],
    tenant: str = "quanticdream",
) -> dict:
    return {
        "status": status,
        "sourceId": source_id,
        "source": _source(source_id, tenant=tenant, api_url=api_url),
    }


def _ashby_manual(status: str, source_id: str = ASHBY_API_ID, *, tenant: str = "weekend") -> dict:
    return {
        "status": status,
        "sourceId": source_id,
        "source": {
            "id": source_id,
            "adapter": "ashby",
            "tenant": tenant,
            "api_url": ASHBY["api_url"],
            "board_url": ASHBY["board_url"],
        },
    }


def _addition(source_id: str, route: dict) -> dict:
    return {"id": source_id, "url": route["board_url"], "route": route}


def _plan(*additions: dict, retirements: list[str] | None = None) -> dict:
    return {"additions": list(additions), "retirements": list(retirements or [])}


def _apply(monkeypatch: pytest.MonkeyPatch, tmp_path, plan: dict, responses: dict):
    calls: list[tuple[str, dict | None]] = []

    def fake_request(base_url, path, *, payload=None, timeout=180):
        calls.append((path, payload))
        result = responses.get(path)
        if callable(result):
            return result(payload)
        if result is not None:
            return result
        raise AssertionError(f"unexpected path {path}")

    monkeypatch.setattr(client, "_request", fake_request)
    log = client.apply_plan("http://container", plan, out_dir=tmp_path)
    return log, calls


def _verify_case(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
    *,
    after_api_url: str = LEVER_EU["api_url"],
    after_active: int = 2,
    status: str = "added",
    route_problems: tuple[str, ...] = (),
    approved: int = 1,
    expect_approved: int = 1,
):
    before = {"active": 1, "pending": 0, "rejected": 0, "stateHash": "a" * 64}
    plan = {**_plan(_addition(LEVER_ID, LEVER_EU)), "before": before, "served": {}}
    log = {
        "additions": [
            {
                "expectedId": LEVER_ID,
                "status": status,
                "resolvedId": LEVER_ID,
                "routeProblems": list(route_problems),
            }
        ],
        "approved": approved,
    }
    after = {
        "summary": {
            "activeCount": after_active,
            "pendingCount": 0,
            "rejectedCount": 0,
            "stateHash": "b" * 64,
        },
        "table": {
            "active": [_source(LEVER_ID, api_url=after_api_url)],
            "pending": [],
            "rejected": [],
        },
    }
    calls: list[str] = []

    def fake_request(base_url, path, *, payload=None, timeout=180):
        calls.append(path)
        return {"approved": 0}

    monkeypatch.setattr(client, "snapshot", lambda *args, **kwargs: after)
    monkeypatch.setattr(client, "_request", fake_request)
    problems, verification = client.verify(
        "http://container",
        plan,
        log,
        out_dir=tmp_path,
        out_ts="t",
        expect_approved=expect_approved,
    )
    return problems, verification, calls


def _verify_retirement_case(monkeypatch: pytest.MonkeyPatch, tmp_path, *, retired_active: bool):
    before = {"active": 2, "pending": 0, "rejected": 0, "stateHash": "a" * 64}
    plan = {"additions": [], "retirements": [OLD_ID], "before": before, "served": {}}
    log = {"additions": [], "demoted": 1, "rejected": 1}
    after = {
        "summary": {
            "activeCount": 2 if retired_active else 1,
            "pendingCount": 0,
            "rejectedCount": 1,
            "stateHash": "b" * 64,
        },
        "table": {
            "active": [{"id": OLD_ID}] if retired_active else [],
            "pending": [],
            "rejected": [],
        },
    }
    calls: list[str] = []

    def fake_request(base_url, path, *, payload=None, timeout=180):
        calls.append(path)
        return {}

    monkeypatch.setattr(client, "snapshot", lambda *args, **kwargs: after)
    monkeypatch.setattr(client, "_request", fake_request)
    problems, _ = client.verify("http://container", plan, log, out_dir=tmp_path, out_ts="t")
    return problems, calls


def test_build_slice_from_rows_keeps_expected_routes() -> None:
    payload = routes.build_slice_from_rows(
        _slice(
            {"id": LEVER_ID, **LEVER_EU},
            {"id": TEAMTAILOR_ID, **TEAMTAILOR},
        )
    )

    assert [item["id"] for item in payload["additions"]] == [LEVER_ID, TEAMTAILOR_ID]
    assert payload["additions"][0]["boardUrl"] == LEVER_EU["board_url"]
    assert payload["additions"][0]["route"]["api_url"] == LEVER_EU["api_url"]
    assert payload["additions"][1]["route"]["tenant"] == "codewizards"
    assert payload["retirements"] == []


def test_build_slice_from_rows_refuses_bad_rows() -> None:
    with pytest.raises(SystemExit, match="duplicate id"):
        routes.build_slice_from_rows(
            _slice({"id": LEVER_ID, **LEVER_EU}, {"id": LEVER_ID, **LEVER_EU})
        )
    with pytest.raises(SystemExit, match="unsupported repoint adapter"):
        routes.build_slice_from_rows(
            _slice(
                {
                    "id": "static:listing_url:https://example.com",
                    "adapter": "static",
                    "board_url": "https://example.com",
                }
            )
        )
    with pytest.raises(SystemExit, match="no board URL"):
        routes.build_slice_from_rows(_slice({"id": LEVER_ID, "adapter": "lever"}))


def test_route_problems_accepts_eu_lever_and_teamtailor() -> None:
    assert (
        routes.route_problems(
            LEVER_EU,
            {"adapter": "lever", "tenant": "quanticdream", "api_url": LEVER_EU["api_url"]},
        )
        == []
    )
    assert (
        routes.route_problems(
            TEAMTAILOR,
            {
                "adapter": "teamtailor",
                "tenant": "codewizards",
                "listing_url": "https://careers.codewizards.io/jobs/",
            },
        )
        == []
    )
    assert routes.route_problems(LEVER_EU, None) == ["manual response has no source row"]


def test_route_problems_rejects_wrong_host_and_tenant() -> None:
    wrong_host = routes.route_problems(
        LEVER_EU,
        {"adapter": "lever", "tenant": "quanticdream", "api_url": LEVER_US},
    )
    assert any("api_url" in problem for problem in wrong_host)

    wrong_tenant = routes.route_problems(
        TEAMTAILOR,
        {
            "adapter": "teamtailor",
            "tenant": "jobs",
            "listing_url": TEAMTAILOR["listing_url"],
        },
    )
    assert any("tenant" in problem for problem in wrong_tenant)


def test_route_problems_treats_path_case_as_one_board() -> None:
    expected = {
        "adapter": "smartrecruiters",
        "tenant": "NvizzioCreations",
        "api_url": "https://api.smartrecruiters.com/v1/companies/NvizzioCreations/postings",
    }
    source = {
        "adapter": "smartrecruiters",
        "tenant": "nvizziocreations",
        "api_url": "https://api.smartrecruiters.com/v1/companies/nvizziocreations/postings",
    }
    assert routes.route_problems(expected, source) == []


def test_build_plan_marks_seen_rows_and_flags_their_route() -> None:
    snap = _snap([_source(api_url=LEVER_US)], active=2, served_active=1)
    plan = client.build_plan(_plan(_addition(LEVER_ID, LEVER_EU)), snap)

    assert plan["additions"][0]["seen"] is True
    assert plan["additions"][0]["seenBucket"] == "active"
    assert any("api_url" in problem for problem in plan["additions"][0]["routeProblems"])
    assert plan["servedMatchesLive"] is False
    assert plan["seenCounts"] == {"active": 1, "pending": 0, "rejected": 0}
    assert plan["approvedAtMost"] == 0
    assert plan["routeTruthWarning"] is True
    assert plan["appVersion"] == "0.3.077"


def test_build_plan_refuses_an_inexact_summary() -> None:
    snap = _snap([])
    snap["summary"]["summaryExact"] = False
    with pytest.raises(SystemExit, match="summaryExact"):
        client.build_plan({"additions": []}, snap)


def test_apply_plan_deletes_a_wrong_route(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(LEVER_ID, LEVER_EU)),
        {
            "/sources/manual": _manual("added", api_url=LEVER_US),
            "/registry/delete": {"deleted": 1},
        },
    )

    assert log["additions"][0]["status"] == "route-mismatch"
    assert log["additions"][0]["deleted"] is True
    assert log["approvalRefused"] is True
    assert [path for path, _ in calls] == ["/sources/manual", "/registry/delete"]


def test_apply_plan_refuses_all_approvals_when_one_row_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    def manual(payload):
        url = str((payload or {}).get("url") or "")
        if "quanticdream" in url:
            return _manual("added", api_url=LEVER_US)
        return _manual("added", PLAYCO_ID, api_url=PLAYCO["api_url"], tenant="playco")

    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(LEVER_ID, LEVER_EU), _addition(PLAYCO_ID, PLAYCO)),
        {"/sources/manual": manual, "/registry/delete": {"deleted": 1}},
    )

    paths = [path for path, _ in calls]
    assert log["approvalRefused"] is True
    assert log["refusedIds"] == [LEVER_ID]
    assert log["pendingIds"] == [PLAYCO_ID]
    assert paths.count("/sources/manual") == 2
    assert "/registry/delete" in paths
    assert "/registry/approve" not in paths


@pytest.mark.parametrize("approved", [0, 1])
def test_apply_plan_counts_a_duplicate(
    monkeypatch: pytest.MonkeyPatch, tmp_path, approved: int
) -> None:
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(LEVER_ID, LEVER_EU)),
        {
            "/sources/manual": _manual("duplicate"),
            "/registry/approve": {"approved": approved},
        },
    )

    assert log["approved"] == approved
    assert log["approvalRefused"] is False
    assert [path for path, _ in calls] == ["/sources/manual", "/registry/approve"]


def test_apply_plan_approves_a_matching_route(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(LEVER_ID, LEVER_EU)),
        {
            "/sources/manual": _manual("added"),
            "/registry/approve": {"approved": 1},
        },
    )

    assert log["additions"][0]["status"] == "added"
    assert log["additions"][0]["routeProblems"] == []
    assert log["approved"] == 1
    assert log["approvalRefused"] is False
    assert [path for path, _ in calls] == ["/sources/manual", "/registry/approve"]


def test_apply_plan_accepts_an_equivalent_ashby_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(ASHBY_BOARD_ID, ASHBY)),
        {
            "/sources/manual": _ashby_manual("added"),
            "/registry/approve": {"approved": 1},
        },
    )

    row = log["additions"][0]
    assert row["status"] == "added"
    assert row["resolvedId"] == ASHBY_API_ID
    assert row["identityFolded"] is True
    assert row["routeProblems"] == []
    assert log["approved"] == 1
    assert log["approvalRefused"] is False
    assert calls == [
        ("/sources/manual", {"url": ASHBY["board_url"]}),
        ("/registry/approve", {"ids": [ASHBY_API_ID]}),
    ]


def test_apply_plan_still_refuses_a_different_ashby_board(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    other_id = "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/other"
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(ASHBY_BOARD_ID, ASHBY)),
        {
            "/sources/manual": _ashby_manual("added", other_id, tenant="other"),
            "/registry/delete": {"deleted": 1},
        },
    )

    row = log["additions"][0]
    assert row["status"] == "id-mismatch"
    assert row["deleted"] is True
    assert "identityFolded" not in row
    assert log["approvalRefused"] is True
    assert calls == [
        ("/sources/manual", {"url": ASHBY["board_url"]}),
        ("/registry/delete", {"ids": [other_id]}),
    ]


def test_apply_plan_refuses_a_static_row_for_the_same_ashby_board(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    static_id = "static:listing_url:https://jobs.ashbyhq.com/weekend"
    manual = {
        "status": "added",
        "sourceId": static_id,
        "source": {
            "id": static_id,
            "adapter": "static",
            "listing_url": "https://jobs.ashbyhq.com/weekend",
        },
    }
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(ASHBY_BOARD_ID, ASHBY)),
        {"/sources/manual": manual, "/registry/delete": {"deleted": 1}},
    )

    row = log["additions"][0]
    assert row["status"] == "id-mismatch"
    assert row["deleted"] is True
    assert "identityFolded" not in row
    assert calls == [
        ("/sources/manual", {"url": ASHBY["board_url"]}),
        ("/registry/delete", {"ids": [static_id]}),
    ]


def test_apply_plan_refuses_a_folded_id_with_a_wrong_route(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    manual = _ashby_manual("added")
    manual["source"]["api_url"] = "https://api.ashbyhq.com/posting-api/job-board/other"
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(_addition(ASHBY_BOARD_ID, ASHBY)),
        {"/sources/manual": manual, "/registry/delete": {"deleted": 1}},
    )

    row = log["additions"][0]
    assert row["status"] == "route-mismatch"
    assert row["deleted"] is True
    assert "identityFolded" not in row
    assert any("api_url" in problem for problem in row["routeProblems"])
    assert calls == [
        ("/sources/manual", {"url": ASHBY["board_url"]}),
        ("/registry/delete", {"ids": [ASHBY_API_ID]}),
    ]


def test_apply_plan_runs_retirements(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    log, calls = _apply(
        monkeypatch,
        tmp_path,
        _plan(retirements=[OLD_ID]),
        {
            "/registry/demote-active": {"demoted": 1},
            "/registry/reject": {"rejected": 1},
        },
    )

    assert log["demoted"] == 1
    assert log["rejected"] == 1
    assert [path for path, _ in calls] == ["/registry/demote-active", "/registry/reject"]


def test_verify_reads_back_counts_and_route(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    problems, verification, _ = _verify_case(monkeypatch, tmp_path)

    assert problems == []
    assert verification["actual"] == {"active": 2, "pending": 0, "rejected": 0}
    assert verification["routeChecked"] == [LEVER_ID]


def test_verify_reports_route_and_count_problems(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    problems, _, _ = _verify_case(
        monkeypatch,
        tmp_path,
        after_api_url=LEVER_US,
        expect_approved=2,
    )

    assert any("after route api_url" in problem for problem in problems)
    assert any("approved 1 != expected 2" in problem for problem in problems)


def test_verify_does_not_probe_a_refused_route(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    problems, _, calls = _verify_case(
        monkeypatch,
        tmp_path,
        status="route-mismatch",
        route_problems=("api_url points to the US host",),
        approved=0,
        after_active=1,
        expect_approved=0,
    )

    assert calls == []
    assert any("route" in problem for problem in problems)


@pytest.mark.parametrize("retired_active", [False, True])
def test_verify_checks_retirements(
    monkeypatch: pytest.MonkeyPatch, tmp_path, retired_active: bool
) -> None:
    problems, calls = _verify_retirement_case(monkeypatch, tmp_path, retired_active=retired_active)

    assert calls == ["/registry/demote-active", "/registry/reject"]
    if retired_active:
        assert any("still in active surface" in problem for problem in problems)
    else:
        assert problems == []


def test_expected_counts_duplicate_active_and_pending() -> None:
    before = {"active": 1, "pending": 0, "rejected": 0}
    active_duplicate = {"approved": 0, "additions": [{"status": "duplicate"}]}
    pending_duplicate = {"approved": 1, "additions": [{"status": "duplicate"}]}

    assert client.expected_counts(before, active_duplicate) == {
        "active": 1,
        "pending": 0,
        "rejected": 0,
    }
    pending_before = {"active": 1, "pending": 1, "rejected": 0}
    assert client.expected_counts(pending_before, pending_duplicate) == {
        "active": 2,
        "pending": 0,
        "rejected": 0,
    }


def test_needs_route_truth_for_eu_lever_and_custom_teamtailor() -> None:
    assert routes.needs_route_truth(LEVER_EU)
    assert routes.needs_route_truth(TEAMTAILOR)
    assert not routes.needs_route_truth({"adapter": "lever", "api_url": LEVER_US})


def test_main_refuses_apply_without_expect_counts(capsys) -> None:
    with pytest.raises(SystemExit) as exc:
        client.main(
            [
                "--base-url",
                "http://container",
                "--slice",
                "slice.json",
                "--apply",
            ]
        )

    assert exc.value.code == 2
    captured = capsys.readouterr()
    assert "--expect-additions" in captured.err
    assert "--expect-retirements" in captured.err


def test_apply_refusal_for_builds_below_the_fix_version() -> None:
    major, minor, patch = routes.version_tuple(routes.MANUAL_ADD_FIX_VERSION)
    above = f"{major}.{minor}.{patch + 1}"
    for version in ("0.3.077", "0.3.078", "0.3.079"):
        assert version in client.apply_refusal(
            {"routeTruthWarning": True, "appVersion": version}, apply=True
        )
    for version in (routes.MANUAL_ADD_FIX_VERSION, above):
        assert (
            client.apply_refusal({"routeTruthWarning": True, "appVersion": version}, apply=True)
            == ""
        )
    assert (
        client.apply_refusal({"routeTruthWarning": True, "appVersion": "0.3.079"}, apply=False)
        == ""
    )
    assert (
        client.apply_refusal({"routeTruthWarning": False, "appVersion": "0.3.077"}, apply=True)
        == ""
    )
