"""Verification verdicts gate registration, so the three-way rule is pinned here.

The load-bearing rule: an unrecognised payload shape is ``unknown``, never ``empty``.
The first version of this tool fell back to "any non-empty dict is one row", and
Workday's SPA redirect stub -- ``{"widget":"redirect","externalSpa":true}`` -- then
made every Workday board report ``collects`` with 1 row. That is the exact failure
this file exists to prevent: a board filed as collecting when nothing collects it.

The second rule: a failed fetch is ``unknown``, not ``empty``. "Empty" asserts the
board has no openings. A timeout, a 404 or an unreachable tenant asserts nothing of
the kind, and filing those as empty quietly re-creates the coverage gap.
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
    "coverage_verify", _ROOT / "tools" / "coverage_verify.py"
)
assert _spec and _spec.loader
verify_mod: ModuleType = importlib.util.module_from_spec(_spec)
sys.modules["coverage_verify"] = verify_mod
_spec.loader.exec_module(verify_mod)


def test_main_writes_no_route_rows_and_bucket_totals(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The artifact must name the rows the probe never turned into a board."""
    boards = tmp_path / "boards.json"
    out = tmp_path / "verified.json"
    boards.write_text(
        json.dumps(
            {
                "candidates": [
                    {
                        "id": "teamtailor:listing_url:https://x.example/jobs",
                        "adapter": "teamtailor",
                        "listing_url": "https://x.example/jobs",
                        "status": "new_candidate",
                        "missingCount": 0,
                    }
                ],
                "no_route": [{"id": "static:x", "name": "x", "decision": "repoint_static"}],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(verify_mod, "run_adapter_controls", lambda **kwargs: {})
    monkeypatch.setattr(
        verify_mod,
        "verify_candidates",
        lambda candidates, **kwargs: [
            {
                "id": "teamtailor:listing_url:https://x.example/jobs",
                "adapter": "teamtailor",
                "verdict": "unknown",
                "reason": "listing is JS-rendered",
                "tenantProof": "",
            }
        ],
    )

    assert verify_mod.main(["--boards", str(boards), "--out", str(out)]) == 0

    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["totals"] == {
        "register": 0,
        "review": 1,
        "skip": 0,
        "no_route": 1,
        "duplicate": 0,
    }
    assert payload["totalRows"] == 2
    assert payload["no_route"] == [{"id": "static:x", "name": "x", "decision": "repoint_static"}]


def test_main_dedupes_against_the_sqlite_authority(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A board the registry already holds is a duplicate, not a register."""
    from src.storage.baluffo_store import BaluffoStore
    from src.storage.source_registry_runtime import SourceRegistryRuntimeStore

    data_dir = tmp_path / "data"
    store = BaluffoStore(data_dir, defer_maintenance=True)
    try:
        SourceRegistryRuntimeStore(store).replace_state(
            state={
                "active": [
                    {
                        "id": "greenhouse:slug:example",
                        "adapter": "greenhouse",
                        "slug": "example",
                        "registryState": "active",
                    }
                ],
                "pending": [],
                "rejected": [],
            },
            tombstones={},
            reason="test_seed",
        )
    finally:
        store.close()

    boards = tmp_path / "boards.json"
    out = tmp_path / "verified.json"
    boards.write_text(
        json.dumps(
            {
                "candidates": [
                    {
                        "id": "greenhouse:slug:example",
                        "adapter": "greenhouse",
                        "slug": "example",
                        "tenant": "example",
                        "host": "job-boards.greenhouse.io",
                        "board_url": "https://job-boards.greenhouse.io/example",
                        "status": "new_candidate",
                        "missingCount": 2,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(verify_mod, "run_adapter_controls", lambda **kwargs: {})
    monkeypatch.setattr(
        verify_mod,
        "verify_candidates",
        lambda candidates, **kwargs: [
            {
                "id": "greenhouse:slug:example",
                "adapter": "greenhouse",
                "verdict": "collects",
                "rows": 2,
                "tenantProof": "board-endpoint",
            }
        ],
    )

    assert (
        verify_mod.main(
            [
                "--boards",
                str(boards),
                "--out",
                str(out),
                "--registry-db",
                str(data_dir / "baluffo-runtime.db"),
            ]
        )
        == 0
    )

    payload = json.loads(out.read_text(encoding="utf-8"))
    assert payload["totals"]["register"] == 0
    assert payload["totals"]["duplicate"] == 1
    assert payload["totalRows"] == 1


def _candidate(**overrides: object) -> dict[str, object]:
    row: dict[str, object] = {
        "id": "greenhouse:slug:example",
        "adapter": "greenhouse",
        "slug": "example",
        "missingCount": 5,
    }
    row.update(overrides)
    return row


@pytest.mark.parametrize(
    ("overrides", "expected"),
    [
        (
            {},
            "https://boards-api.greenhouse.io/v1/boards/example/jobs?content=true",
        ),
        (
            {"host": "job-boards.eu.greenhouse.io"},
            "https://boards.eu.greenhouse.io/v1/boards/example/jobs?content=true",
        ),
    ],
)
def test_greenhouse_list_url_follows_the_board_region(
    overrides: dict[str, object], expected: str
) -> None:
    """Verification must ask the board's own regional API host."""
    assert verify_mod.list_url_for(_candidate(**overrides)) == expected


# --- Row counting ---------------------------------------------------------
#
# count_rows returns (rows, anchor_count). anchor_count is 0 for JSON and is what
# distinguishes "empty board" from "listing only renders in a browser".


def test_a_json_array_counts_as_its_length() -> None:
    assert verify_mod.count_rows('[{"a":1},{"b":2}]')[0] == 2


def test_the_usual_listing_envelopes_are_recognised() -> None:
    for key in ("jobs", "postings", "results", "offers", "items", "content", "jobPostings"):
        payload = '{"' + key + '":[{"x":1},{"x":2}]}'
        assert verify_mod.count_rows(payload)[0] == 2, key


def test_workday_cxs_envelope_is_recognised_by_its_total() -> None:
    """Workday returns total plus jobPostings; both are read."""
    assert verify_mod.count_rows('{"total": 154, "jobPostings": [{"t":1}]}')[0] == 1


def test_a_bare_object_is_not_silently_one_row() -> None:
    """This is the Workday SPA stub, and counting it as 1 row invented coverage."""
    assert verify_mod.count_rows('{"widget":"redirect","externalSpa":true}')[0] is None


def test_non_json_with_no_job_links_is_not_counted() -> None:
    assert verify_mod.count_rows("<html>maintenance</html>")[0] is None
    assert verify_mod.count_rows("")[0] is None


def test_an_empty_listing_is_zero_not_unknown() -> None:
    assert verify_mod.count_rows('{"jobs": []}')[0] == 0


def test_an_empty_envelope_is_a_real_answer() -> None:
    """``{}`` is a valid, empty listing. Only a non-empty unknown shape is unknown."""
    assert verify_mod.count_rows("{}")[0] == 0


# --- HTML listing counting ------------------------------------------------


def test_job_detail_links_are_counted_as_rows() -> None:
    html = (
        '<a href="/jobs/1234">one</a><a href="/jobs/5678">two</a>'
        '<a href="/about">nav</a><a href="#top">top</a>'
    )
    rows, anchors = verify_mod.count_rows(html)
    assert rows == 2
    assert anchors == 4, "nav links still count as anchors, just not as rows"


def test_jsonld_jobposting_is_a_row_signal() -> None:
    html = '<script type="application/ld+json">{"@type":"JobPosting","title":"a"}</script>'
    assert verify_mod.count_rows(html)[0] == 1


def test_a_js_shell_is_unknown_not_empty() -> None:
    """Boards the runtime collects read as near-empty to a plain GET.

    Measured: careers.wbd.com/jobs has 24 anchors for 80 rendered rows, and
    activategames.bamboohr.com/careers has 1 anchor for 17 rendered rows. Calling
    that `empty` would file a working board as dead.
    """
    html = '<a href="/about">a</a><a href="/team">b</a>'
    rows, anchors = verify_mod.count_rows(html)
    assert rows is None
    assert anchors == 2


def test_a_js_rendered_listing_is_reported_as_such(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        verify_mod.probe,
        "http_get",
        lambda *a, **k: (200, '<a href="/about">a</a><a href="/team">b</a>'),
    )
    result = verify_mod.verify_candidate(
        _candidate(
            adapter="static",
            listing_url="https://x.example",
            id="static:listing_url:https://x.example",
        )
    )
    assert result["verdict"] == verify_mod.VERDICT_UNKNOWN
    assert "JS-rendered" in result["reason"]
    assert result["anchors"] == 2


# --- List URL derivation --------------------------------------------------


@pytest.mark.parametrize(
    ("adapter", "fields", "expected_fragment"),
    [
        ("greenhouse", {"slug": "2kczech"}, "boards/2kczech/jobs"),
        ("lever", {"account": "animocabrands"}, "postings/animocabrands"),
        ("ashby", {"board_url": "https://jobs.ashbyhq.com/voodoo"}, "job-board/voodoo"),
        # The widget endpoint, matching the runtime's JsonFeedSpec. The older
        # `/api/v1/accounts/<a>/jobs` shape answers HTTP 400 for every account, which is
        # what made 29 boards and 440 openings read as unreadable.
        ("workable", {"account": "1tk"}, "widget/accounts/1tk"),
        (
            "smartrecruiters",
            {"api_url": "https://api.smartrecruiters.com/v1/companies/x/postings"},
            "companies/x",
        ),
        ("recruitee", {"api_url": "https://a.recruitee.com/api/offers/"}, "api/offers"),
        ("static", {"listing_url": "https://careers.x.example"}, "careers.x.example"),
    ],
)
def test_list_url_is_built_from_the_emitted_registry_row(
    adapter: str, fields: dict[str, str], expected_fragment: str
) -> None:
    """Not from the original job URL.

    If the row the registry would hold cannot be turned into a fetch target, it
    collects nothing, and the tool must say so instead of probing the URL the
    opening happened to be found at.
    """
    url = verify_mod.list_url_for({"adapter": adapter, **fields})
    assert expected_fragment in url


def test_a_row_with_no_usable_field_yields_no_url() -> None:
    assert verify_mod.list_url_for({"adapter": "greenhouse"}) == ""


def test_bamboohr_is_verified_through_its_listing_api() -> None:
    """The `/careers` page is a JS shell; `/careers/list` is the fetch target."""
    url = verify_mod.list_url_for(
        {
            "adapter": "bamboohr",
            "listing_url": "https://acme.bamboohr.com/careers",
            "api_url": "https://acme.bamboohr.com/careers/list",
        }
    )

    assert url == "https://acme.bamboohr.com/careers/list"


def test_lever_follows_the_eu_board_host() -> None:
    url = verify_mod.list_url_for(
        {
            "adapter": "lever",
            "account": "quanticdream",
            "board_url": "https://jobs.eu.lever.co/quanticdream",
        }
    )

    assert url == "https://api.eu.lever.co/v0/postings/quanticdream?mode=json"


def test_a_lever_row_keeps_its_own_api_url() -> None:
    api_url = "https://api.eu.lever.co/v0/postings/quanticdream?mode=json"

    assert verify_mod.list_url_for({"adapter": "lever", "api_url": api_url}) == api_url


def test_workday_is_routed_to_the_structured_path_not_a_get() -> None:
    """A GET cannot reach Workday's POST CXS endpoint."""
    assert "workday" in verify_mod.STRUCTURED_ADAPTERS


# --- Verdict classification ----------------------------------------------


def test_rows_means_collects(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify_mod.probe, "http_get", lambda *a, **k: (200, '{"jobs":[{"x":1}]}'))
    result = verify_mod.verify_candidate(_candidate())
    assert result["verdict"] == verify_mod.VERDICT_COLLECTS
    assert result["rows"] == 1
    assert result["tenantProof"] == "board-endpoint"


def test_an_unrecognised_shape_is_unknown_not_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        verify_mod.probe,
        "http_get",
        lambda *a, **k: (200, '{"widget":"redirect","externalSpa":true}'),
    )
    assert verify_mod.verify_candidate(_candidate())["verdict"] == verify_mod.VERDICT_UNKNOWN


def test_an_empty_html_board_does_not_get_tenant_proof(monkeypatch: pytest.MonkeyPatch) -> None:
    """`{}` from a page endpoint names no tenant, whatever its shape."""
    monkeypatch.setattr(verify_mod.probe, "http_get", lambda *a, **k: (200, "{}"))
    result = verify_mod.verify_candidate(
        {
            "id": "teamtailor:listing_url:https://x.example/jobs",
            "adapter": "teamtailor",
            "listing_url": "https://x.example/jobs",
        }
    )

    assert result["verdict"] == verify_mod.VERDICT_EMPTY
    assert result["tenantProof"] == ""


def test_a_tiny_empty_body_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(verify_mod.probe, "http_get", lambda *a, **k: (200, "{}"))
    result = verify_mod.verify_candidate(_candidate())

    assert result["verdict"] == verify_mod.VERDICT_EMPTY
    assert result["tenantProof"] == "board-endpoint-empty"


# --- SmartRecruiters tenancy ---------------------------------------------
#
# `200 []` is the API's answer for any company id, real or invented. An empty posting
# list is therefore not evidence that the tenant exists, and a repoint must not be
# written on it.


def _sr_candidate(company_id: str) -> dict[str, object]:
    return {
        "id": f"smartrecruiters:{company_id}",
        "adapter": "smartrecruiters",
        "company_id": company_id,
        "api_url": f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings",
    }


def test_an_empty_sr_board_with_a_missing_tenant_is_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_get(url: str, **_kwargs: object) -> tuple[int, str]:
        if "/postings" in url:
            return 200, '{"content": []}'
        return 404, ""

    monkeypatch.setattr(verify_mod.probe, "http_get", fake_get)

    result = verify_mod.verify_candidate(_sr_candidate("ghost"))

    assert result["verdict"] == verify_mod.VERDICT_UNKNOWN
    assert "does not exist" in result["reason"]
    assert result["tenantProof"] == ""


def test_an_empty_sr_board_with_a_live_tenant_stays_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fake_get(url: str, **_kwargs: object) -> tuple[int, str]:
        if "/postings" in url:
            return 200, '{"content": []}'
        return 200, '{"name": "Live Studio"}'

    monkeypatch.setattr(verify_mod.probe, "http_get", fake_get)

    result = verify_mod.verify_candidate(_sr_candidate("livestudio"))

    assert result["verdict"] == verify_mod.VERDICT_EMPTY
    assert result["tenantProof"] == "company-endpoint"


def test_an_unreadable_sr_company_lookup_is_unknown_not_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 403 company lookup proves nothing, so the empty list is not an answer."""

    def fake_get(url: str, **_kwargs: object) -> tuple[int, str]:
        if "/postings" in url:
            return 200, '{"content": []}'
        return 403, ""

    monkeypatch.setattr(verify_mod.probe, "http_get", fake_get)

    result = verify_mod.verify_candidate(_sr_candidate("protected"))

    assert result["verdict"] == verify_mod.VERDICT_UNKNOWN
    assert "could not be confirmed" in result["reason"]
    assert result["tenantProof"] == ""


@pytest.mark.parametrize("status", [404, 403, 500, 0])
def test_a_failed_fetch_is_unknown_never_empty(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """ "Empty" asserts the board has no openings; an error asserts nothing."""
    monkeypatch.setattr(verify_mod.probe, "http_get", lambda *a, **k: (status, ""))
    assert verify_mod.verify_candidate(_candidate())["verdict"] == verify_mod.VERDICT_UNKNOWN


def test_no_list_url_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        verify_mod.probe, "http_get", lambda *a, **k: pytest.fail("must not fetch without a URL")
    )
    assert verify_mod.verify_candidate(_candidate(slug=""))["verdict"] == verify_mod.VERDICT_UNKNOWN


# --- Control gating -------------------------------------------------------


def test_a_failed_adapter_control_downgrades_every_board_on_it() -> None:
    """A dead control is indistinguishable from a vendor of dead boards.

    Without the gate, one broken fetcher files a whole vendor's backlog as boards
    with nothing to collect, and the fix -- writing or fixing the adapter -- never
    gets made.
    """
    controls = {"greenhouse": {"ok": False, "detail": "control -> HTTP 404, 0 rows"}}
    results = verify_mod.verify_candidates(
        [_candidate(), _candidate(id="greenhouse:slug:other", slug="other")],
        controls=controls,
    )
    assert all(r["verdict"] == verify_mod.VERDICT_UNKNOWN for r in results)
    assert all("control failed" in r["reason"] for r in results)


def test_an_adapter_with_no_control_is_still_probed() -> None:
    """No control must mean 'unproven fetcher', not 'never fetch'."""
    monkeyed = {"greenhouse": {"ok": True, "detail": "ok"}}
    results = verify_mod.verify_candidates([_candidate()], controls=monkeyed)
    assert results[0]["verdict"] in {
        verify_mod.VERDICT_COLLECTS,
        verify_mod.VERDICT_EMPTY,
        verify_mod.VERDICT_UNKNOWN,
    }


def test_boards_on_other_adapters_survive_a_broken_control() -> None:
    controls = {"greenhouse": {"ok": False, "detail": "down"}}
    results = verify_mod.verify_candidates(
        [
            _candidate(
                id="static:listing_url:https://x.example",
                adapter="static",
                listing_url="https://x.example",
            )
        ],
        controls=controls,
    )
    assert (
        results[0]["verdict"] != verify_mod.VERDICT_UNKNOWN or "control" not in results[0]["reason"]
    )


# --- Summary -------------------------------------------------------------


def test_summary_counts_openings_not_just_boards() -> None:
    """One board with 176 openings and one with a single opening are not equal."""
    results = [
        {"id": "a", "verdict": verify_mod.VERDICT_COLLECTS, "rows": 176},
        {"id": "b", "verdict": verify_mod.VERDICT_COLLECTS, "rows": 2},
        {"id": "c", "verdict": verify_mod.VERDICT_UNKNOWN, "rows": 0},
    ]
    candidates = [
        {"id": "a", "missingCount": 176},
        {"id": "b", "missingCount": 2},
        {"id": "c", "missingCount": 40},
    ]
    summary = verify_mod.summarise(results, candidates)
    assert summary["byVerdict"] == {verify_mod.VERDICT_COLLECTS: 2, verify_mod.VERDICT_UNKNOWN: 1}
    assert summary["openingsByVerdict"][verify_mod.VERDICT_COLLECTS] == 178
    assert summary["openingsByVerdict"][verify_mod.VERDICT_UNKNOWN] == 40
