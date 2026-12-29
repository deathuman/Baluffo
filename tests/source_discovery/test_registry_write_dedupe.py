"""Write-time board dedupe: identity, each write path, and the report counters."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any
from unittest import mock

from scripts.provider_migration_staging_refresh import (
    _filter_staged_board_duplicates as filter_staged_board_duplicates,
)
from src.bridge.admin_registry_api import add_manual_source
from src.bridge.routes.post_routes_admin import handle_post
from src.source_discovery import orchestrator_finalize
from src.source_discovery.orchestrator_finalize import (
    _dedupe_new_registry_candidates,
    finalize_run,
)
from src.source_discovery.orchestrator_runtime import DiscoveryRunDeps, DiscoveryRunState
from src.source_discovery.schemas import DiscoveryReportSchema
from src.source_registry_auto_approval import apply_discovery_auto_approval
from src.source_registry_board_identity import (
    SHARED_ATS_ROOT_DOMAINS,
    board_identity,
    chain_identity,
    filter_new_registry_rows,
    find_board_duplicate,
    static_root_domain,
)
from src.source_registry_identity import ensure_source_id, source_identity, unique_sources
from src.source_registry_pending_merge import merge_run_pending_rows
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.inline_bridge_builders import (
    make_bridge_test_registry_pending_review_323,
)
from tests.helpers.json_files import load_json_object_copy

VOOODOO_BOARD = {
    "id": "ashby:board_url:https://jobs.ashbyhq.com/voodoo",
    "adapter": "ashby",
    "name": "Voodoo (Ashby)",
    "studio": "Voodoo",
    "board_url": "https://jobs.ashbyhq.com/voodoo",
}
VOODOO_API = {
    "id": "ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/voodoo",
    "adapter": "ashby",
    "name": "Voodoo (Ashby API)",
    "studio": "Voodoo",
    "api_url": "https://api.ashbyhq.com/posting-api/job-board/voodoo",
}


def test_api_and_board_url_forms_of_one_board_have_one_identity() -> None:
    assert board_identity(VOOODOO_BOARD) == board_identity(VOODOO_API) == "ashby:voodoo"


def test_static_page_on_provider_host_uses_the_native_provider_identity() -> None:
    cases = [
        (
            "static",
            "https://activategames.bamboohr.com/careers",
            {"adapter": "bamboohr", "subdomain": "activategames"},
            "bamboohr:activategames",
        ),
        (
            "static",
            "https://boards.greenhouse.io/studiokraftonboard/jobs",
            {"adapter": "greenhouse", "slug": "studiokraftonboard"},
            "greenhouse:studiokraftonboard",
        ),
        (
            "static",
            "https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite",
            {
                "adapter": "workday",
                "listing_url": "https://nvidia.wd5.myworkdayjobs.com/NVIDIAExternalCareerSite",
            },
            "workday:nvidia.wd5:nvidiaexternalcareersite",
        ),
        (
            "static",
            "https://careers.smartrecruiters.com/GIANTSSoftwareGmbH",
            {"adapter": "smartrecruiters", "company_id": "GIANTSSoftwareGmbH"},
            "smartrecruiters:giantssoftwaregmbh",
        ),
        (
            "static",
            "https://jobs.ashbyhq.com/argus/jobs",
            {"adapter": "ashby", "board_url": "https://jobs.ashbyhq.com/argus"},
            "ashby:argus",
        ),
        (
            "static",
            "https://flowplay.breezy.hr/",
            {"adapter": "breezy", "subdomain": "flowplay"},
            "breezy:flowplay",
        ),
        (
            "static",
            "https://jobs.lever.co/acme",
            {"adapter": "lever", "account": "acme"},
            "lever:acme",
        ),
        (
            "static",
            "https://apply.workable.com/acme/",
            {"adapter": "workable", "account": "acme"},
            "workable:acme",
        ),
        (
            "static",
            "https://awaceb.teamtailor.com/jobs",
            {"adapter": "teamtailor", "listing_url": "https://awaceb.teamtailor.com/jobs"},
            "teamtailor:awaceb",
        ),
        (
            "static",
            "https://11bitstudios.recruitee.com/",
            {"adapter": "recruitee", "subdomain": "11bitstudios"},
            "recruitee:11bitstudios",
        ),
        (
            "static",
            "https://aesir.jobs.personio.com/",
            {"adapter": "personio", "subdomain": "aesir"},
            "personio:aesir",
        ),
        (
            "static",
            "https://gameplaygalaxy.pinpointhq.com/jobs",
            {"adapter": "pinpoint", "subdomain": "gameplaygalaxy"},
            "pinpoint:gameplaygalaxy",
        ),
        (
            "static",
            "https://app.dover.com/jobs/hatsulabs",
            {"adapter": "dover", "board_url": "https://app.dover.com/jobs/hatsulabs"},
            "dover:hatsulabs",
        ),
    ]
    for adapter, url, native_locator, expected in cases:
        static_row = {"adapter": adapter, "listing_url": url}
        native_row = native_locator
        assert board_identity(static_row) == expected, url
        assert board_identity(native_row) == expected, native_locator
        matched, bucket = find_board_duplicate(
            static_row, active_rows=[dict(native_row, id=f"native:{expected}")]
        )
        assert matched is not None and bucket == "active", url


def test_shared_ats_roots_never_form_static_chains() -> None:
    urls = (
        "https://alpha.bamboohr.com/careers",
        "https://beta.bamboohr.com/careers",
        "https://alpha.wd1.myworkdayjobs.com/Site",
        "https://beta.wd2.myworkdayjobs.com/Site",
        "https://app.dover.com/jobs/alpha",
        "https://app.dover.com/jobs/beta",
        "https://careers.smartrecruiters.com/Alpha",
        "https://careers.smartrecruiters.com/Beta",
        "https://alpha.breezy.hr/",
        "https://beta.breezy.hr/",
        "https://boards.greenhouse.io/alpha",
        "https://boards.greenhouse.io/beta",
        "https://jobs.lever.co/alpha",
        "https://jobs.lever.co/beta",
        "https://jobs.ashbyhq.com/alpha",
        "https://jobs.ashbyhq.com/beta",
        "https://apply.workable.com/alpha/",
        "https://apply.workable.com/beta/",
        "https://alpha.teamtailor.com/jobs",
        "https://beta.teamtailor.com/jobs",
        "https://alpha.recruitee.com/",
        "https://beta.recruitee.com/",
        "https://alpha.pinpointhq.com/jobs",
        "https://beta.pinpointhq.com/jobs",
        "https://alpha.jobs.personio.com/",
        "https://beta.jobs.personio.de/",
    )
    for url in urls:
        row = {"adapter": "static", "listing_url": url}
        assert static_root_domain(row) == "", url
        assert chain_identity(row) == ("", "", ""), url
    assert {
        "bamboohr.com",
        "myworkdayjobs.com",
        "dover.com",
        "smartrecruiters.com",
        "breezy.hr",
        "greenhouse.io",
        "lever.co",
        "ashbyhq.com",
        "workable.com",
        "teamtailor.com",
        "recruitee.com",
        "pinpointhq.com",
    } <= SHARED_ATS_ROOT_DOMAINS


def test_studio_owned_subdomains_still_share_a_root_chain() -> None:
    left = {"adapter": "static", "listing_url": "https://careers.digital-legends.com/jobs"}
    right = {"adapter": "static", "listing_url": "https://digital-legends.com/careers"}
    assert static_root_domain(left) == "digital-legends.com"
    assert chain_identity(left) == chain_identity(right)


def test_bare_provider_root_stays_a_static_page_identity() -> None:
    row = {"adapter": "static", "listing_url": "https://www.greenhouse.io/"}
    assert board_identity(row).startswith("static:")


def test_custom_host_provider_rows_keep_the_generic_board_identity() -> None:
    for adapter in ("ashby", "greenhouse", "lever", "workable", "smartrecruiters"):
        row = {"adapter": adapter, "api_url": "https://jobs.example.com/board"}
        assert board_identity(row) == f"{adapter}:jobs.example.com/board"
        duplicate, bucket = find_board_duplicate(row, active_rows=[dict(row)])
        assert duplicate is not None and bucket == "active"


def test_pinpoint_generic_api_endpoint_does_not_become_a_tenant() -> None:
    generic = {"id": "pinpoint:subdomain:app", "adapter": "pinpoint"}
    assert board_identity(generic) == ""
    row = {
        "adapter": "pinpoint",
        "api_url": "https://app.pinpointhq.com/postings.json",
        "board_url": "https://tripledotstudios.pinpointhq.com/jobs",
    }
    assert board_identity(row) == "pinpoint:tripledotstudios"


def test_dover_board_url_and_api_url_are_the_same_board() -> None:
    board = {"adapter": "dover", "board_url": "https://app.dover.com/jobs/hatsulabs"}
    api = {
        "adapter": "dover",
        "api_url": "https://app.dover.com/api/v1/careers-page-slug/hatsulabs",
    }
    assert board_identity(board) == board_identity(api) == "dover:hatsulabs"


def test_ashby_jobs_suffix_and_plain_board_url_are_the_same_board() -> None:
    plain = {"adapter": "ashby", "board_url": "https://jobs.ashbyhq.com/argus"}
    jobs = {"adapter": "ashby", "board_url": "https://jobs.ashbyhq.com/argus/jobs"}
    assert board_identity(plain) == board_identity(jobs)


def test_different_tenants_and_different_adapters_stay_distinct() -> None:
    first = {"adapter": "ashby", "board_url": "https://jobs.ashbyhq.com/studio-a"}
    second = {"adapter": "ashby", "board_url": "https://jobs.ashbyhq.com/studio-b"}
    other_adapter = {"adapter": "lever", "account": "studio-a"}
    assert board_identity(first) != board_identity(second)
    assert board_identity(first) != board_identity(other_adapter)


def test_workday_host_and_site_both_belong_to_identity() -> None:
    intel = {
        "adapter": "workday",
        "listing_url": "https://intel.wd1.myworkdayjobs.com/en-us/external",
    }
    xbox = {
        "adapter": "workday",
        "listing_url": "https://xboxgaming.wd1.myworkdayjobs.com/external",
    }
    assert board_identity(intel) != board_identity(xbox)
    assert board_identity(intel).startswith("workday:intel.wd1:")


def test_static_variants_collapse_but_two_real_pages_stay_apart() -> None:
    left = {"adapter": "static", "listing_url": "https://www.about-fun.com/jobs/"}
    right = {"adapter": "static", "listing_url": "https://about-fun.com/jobs#openings"}
    other_page = {"adapter": "static", "listing_url": "https://about-fun.com/careers"}
    assert board_identity(left) == board_identity(right)
    assert board_identity(left) != board_identity(other_page)


def test_new_row_duplicate_against_pending_is_caught() -> None:
    kept, skipped = filter_new_registry_rows(
        [dict(VOODOO_API)],
        pending_rows=[dict(VOOODOO_BOARD)],
    )
    assert kept == []
    assert skipped[0]["reason"] == "duplicate_of_existing"
    assert skipped[0]["matchedSourceId"] == VOOODOO_BOARD["id"]
    assert skipped[0]["matchedState"] == "pending"


def test_new_row_duplicate_against_active_is_caught() -> None:
    kept, skipped = filter_new_registry_rows(
        [dict(VOODOO_API)],
        active_rows=[dict(VOOODOO_BOARD)],
    )
    assert kept == []
    assert skipped[0]["matchedState"] == "active"


def test_discovery_helper_keeps_duplicate_out_and_marks_the_report_row() -> None:
    unique = {
        "id": "ashby:board_url:https://jobs.ashbyhq.com/other",
        "adapter": "ashby",
        "studio": "Other",
        "board_url": "https://jobs.ashbyhq.com/other",
    }
    report_rows = [dict(VOODOO_API), dict(unique)]
    with mock.patch(
        "src.source_discovery.orchestrator_finalize.filter_new_registry_rows",
        wraps=filter_new_registry_rows,
    ) as checked:
        kept, payload = _dedupe_new_registry_candidates(
            active_rows=[dict(VOOODOO_BOARD)],
            pending_rows=[],
            queued_candidates=[dict(VOODOO_API), dict(unique)],
            report_candidates=report_rows,
        )

    checked.assert_called_once()
    assert [row["id"] for row in kept] == [unique["id"]]
    assert payload["duplicateCount"] == 1
    assert payload["byMatchedState"] == {"active": 1}
    assert payload["examples"][0]["matchedSourceId"] == VOOODOO_BOARD["id"]
    assert report_rows[0]["registryWriteDuplicate"] is True
    assert report_rows[0]["duplicateOfExistingSourceId"] == VOOODOO_BOARD["id"]
    assert report_rows[0]["dropReason"] == "duplicate_of_existing"


def test_discovery_helper_leaves_an_existing_pending_row_in_the_merge() -> None:
    pending = {**VOODOO_API, "jobsFound": 1}
    kept, payload = _dedupe_new_registry_candidates(
        active_rows=[],
        pending_rows=[pending],
        queued_candidates=[{**VOODOO_API, "jobsFound": 4}],
        report_candidates=[],
    )
    assert [row["id"] for row in kept] == [VOODOO_API["id"]]
    assert payload["duplicateCount"] == 0
    assert payload["existingPendingCount"] == 1


def test_pending_merge_records_the_matched_row_when_it_drops_a_duplicate() -> None:
    audit: dict[str, int] = {}
    duplicates: list[dict[str, Any]] = []
    merged, restaged, _updated = merge_run_pending_rows(
        [dict(VOOODOO_BOARD)],
        [dict(VOODOO_API)],
        audit=audit,
        board_duplicates=duplicates,
    )
    assert [row["id"] for row in merged] == [VOOODOO_BOARD["id"]]
    assert restaged == 0
    assert audit["rowsDroppedBoardDuplicate"] == 1
    assert duplicates[0]["matchedSourceId"] == VOOODOO_BOARD["id"]
    assert duplicates[0]["matchedState"] == "pending"


def test_migration_import_calls_the_shared_check() -> None:
    with mock.patch(
        "scripts.provider_migration_staging_refresh.filter_new_registry_rows",
        wraps=filter_new_registry_rows,
    ) as checked:
        kept, skipped = filter_staged_board_duplicates(
            [dict(VOODOO_API)],
            active_rows=[dict(VOOODOO_BOARD)],
            pending_rows=[],
        )
    checked.assert_called_once()
    assert kept == []
    assert skipped[0]["matchedSourceId"] == VOOODOO_BOARD["id"]


def test_discovery_report_schema_keeps_registry_write_dedupe_counters() -> None:
    report = {
        "summary": {
            "registryWriteDedupeCount": 2,
            "registryWriteDedupeByState": {"active": 1, "pending": 1},
        },
        "registryWriteDedupe": {
            "checkedCount": 3,
            "keptCount": 1,
            "duplicateCount": 2,
            "examples": [],
        },
    }
    validated = DiscoveryReportSchema.model_validate(report).model_dump()
    assert validated["summary"]["registryWriteDedupeCount"] == 2
    assert validated["registryWriteDedupe"]["duplicateCount"] == 2


class _ApprovalApi:
    def __init__(self, root: Path, state: dict[str, list[dict[str, Any]]]) -> None:
        self.APPROVAL_STATE_PATH = root / "source-approval-state.json"
        self.state = state

    def load_state(self) -> dict[str, list[dict[str, Any]]]:
        return {bucket: [dict(row) for row in rows] for bucket, rows in self.state.items()}

    def move_entries(
        self, rows: list[dict[str, Any]], ids: list[str]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        selected = set(ids)
        return make_bridge_test_registry_pending_review_323(
            [dict(row) for row in rows if source_identity(row) in selected],
            [dict(row) for row in rows if source_identity(row) not in selected],
        )

    def source_identity(self, row: dict[str, Any]) -> str:
        return source_identity(row)

    def unique_sources(self, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return unique_sources(rows)

    def persist_state_and_auto_sync(
        self, state: dict[str, list[dict[str, Any]]], *, reason: str = ""
    ) -> dict[str, list[dict[str, Any]]]:
        self.state = state
        return state

    def summarize_state(self, state: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        return {f"{bucket}Count": len(rows) for bucket, rows in state.items()}

    def load_json_object(self, path: Path, default: Any) -> dict[str, Any]:
        return load_json_object_copy(path, default)

    def save_json_atomic(self, path: Path, payload: dict[str, Any]) -> None:
        Path(path).write_text(json.dumps(payload), encoding="utf-8")

    def now_iso(self) -> str:
        return "2026-12-12T12:00:00+00:00"


def test_admin_approve_reports_a_duplicate_and_leaves_it_pending(tmp_path: Path) -> None:
    api = _ApprovalApi(
        tmp_path,
        {"active": [dict(VOOODOO_BOARD)], "pending": [dict(VOODOO_API)], "rejected": []},
    )
    handler = FakeHandler()

    assert handle_post(
        handler,
        api=api,  # type: ignore[arg-type]
        path="/registry/approve",
        payload={"ids": [VOODOO_API["id"]]},
    )

    sent = handler.sent[-1]
    assert sent["status"] == 200
    assert sent["payload"]["approved"] == 0
    assert sent["payload"]["duplicateCount"] == 1
    assert sent["payload"]["duplicates"][0]["matchedSourceId"] == VOOODOO_BOARD["id"]
    assert [row["id"] for row in api.state["active"]] == [VOOODOO_BOARD["id"]]
    assert [row["id"] for row in api.state["pending"]] == [VOODOO_API["id"]]


class _ManualRoot:
    def __init__(self, state: dict[str, list[dict[str, Any]]]) -> None:
        self.state = state
        self.discovery = mock.Mock()
        self.discovery.infer_manual_candidate.return_value = dict(VOODOO_API)

    def normalize_source_url(self, url: str) -> str:
        return url

    def infer_studio_name_from_host(self, url: str) -> str:
        return "Voodoo"

    def ensure_source_id(self, row: dict[str, Any]) -> dict[str, Any]:
        return ensure_source_id(row)

    def now_iso(self) -> str:
        return "2026-12-12T12:00:00+00:00"

    def load_tombstones(self) -> dict[str, Any]:
        return {}

    def is_tombstoned(self, row: dict[str, Any], tombstones: dict[str, Any]) -> bool:
        return False

    def load_state(self) -> dict[str, list[dict[str, Any]]]:
        return self.state

    def find_existing_source_by_url(
        self, state: dict[str, list[dict[str, Any]]], url: str
    ) -> dict[str, Any] | None:
        return None

    def find_existing_static_source_by_studio_domain(self, **kwargs: Any) -> None:
        return None

    def source_identity(self, row: dict[str, Any]) -> str:
        return source_identity(row)

    def summarize_state(self, state: dict[str, list[dict[str, Any]]]) -> dict[str, int]:
        return {f"{bucket}Count": len(rows) for bucket, rows in state.items()}

    def persist_state_and_auto_sync(self, state: Any, **kwargs: Any) -> Any:
        raise AssertionError("duplicate manual source must not write state")


def test_manual_registration_reports_a_duplicate_and_does_not_write() -> None:
    root = _ManualRoot({"active": [dict(VOOODOO_BOARD)], "pending": [], "rejected": []})
    result = add_manual_source(
        "https://jobs.ashbyhq.com/voodoo",
        root_mod=root,
    )
    assert result["status"] == "duplicate"
    assert result["reason"] == "duplicate_of_existing"
    assert result["matchedState"] == "active"
    assert result["sourceId"] == VOOODOO_BOARD["id"]
    assert [row["id"] for row in root.state["pending"]] == []


def test_auto_approval_reports_a_duplicate_pending_row_and_keeps_it_pending(
    tmp_path: Path,
) -> None:
    report: dict[str, Any] = {
        "summary": {"queuedCandidateCount": 1, "approvedCandidateCount": 0},
        "runtime": {},
        "candidates": [{**VOODOO_API, "jobsFound": 3, "sampleCount": 3}],
    }
    next_state, approved = apply_discovery_auto_approval(
        {
            "active": [dict(VOOODOO_BOARD)],
            "pending": [{**VOODOO_API, "jobsFound": 3, "sampleCount": 3}],
            "rejected": [],
        },
        report,
        auto_approve_enabled=True,
        approval_state_path=tmp_path / "approval.json",
        record_approval_state=False,
        now_iso_fn=lambda: "2026-12-12T12:00:00+00:00",
    )

    assert approved == 0
    assert [row["id"] for row in next_state["active"]] == [VOOODOO_BOARD["id"]]
    assert [row["id"] for row in next_state["pending"]] == [VOODOO_API["id"]]
    assert report["approvalDedupe"]["duplicateCount"] == 1
    assert report["summary"]["approvalDedupeCount"] == 1
    assert report["candidates"][0]["approvalDedupeReason"] == "duplicate_of_existing"
    assert report["candidates"][0]["approvalDedupeMatchedSourceId"] == VOOODOO_BOARD["id"]


def test_auto_approval_does_not_stamp_a_report_only_duplicate_as_live(
    tmp_path: Path,
) -> None:
    report: dict[str, Any] = {
        "summary": {"queuedCandidateCount": 1, "approvedCandidateCount": 0},
        "runtime": {},
        "candidates": [
            {
                **VOODOO_API,
                "jobsFound": 3,
                "sampleCount": 3,
                "registryWriteDuplicate": True,
                "duplicateOfExistingSourceId": VOOODOO_BOARD["id"],
                "duplicateOfExistingState": "active",
            }
        ],
    }
    next_state, approved = apply_discovery_auto_approval(
        {"active": [dict(VOOODOO_BOARD)], "pending": [], "rejected": []},
        report,
        auto_approve_enabled=True,
        approval_state_path=tmp_path / "approval.json",
        record_approval_state=False,
        now_iso_fn=lambda: "2026-12-12T12:00:00+00:00",
    )

    assert approved == 0
    assert [row["id"] for row in next_state["active"]] == [VOOODOO_BOARD["id"]]
    assert "liveAt" not in report["candidates"][0]
    assert report["approvalDedupe"]["duplicateCount"] == 1
    assert report["candidates"][0]["approvalDedupeMatchedSourceId"] == VOOODOO_BOARD["id"]


def test_finalize_run_puts_the_write_dedupe_counters_in_the_report(
    tmp_path: Path,
) -> None:
    unique = {
        "id": "ashby:board_url:https://jobs.ashbyhq.com/other",
        "adapter": "ashby",
        "studio": "Other",
        "board_url": "https://jobs.ashbyhq.com/other",
        "jobsFound": 2,
        "evidenceScore": 40,
    }
    state = DiscoveryRunState(
        active=[dict(VOOODOO_BOARD)],
        pending_existing=[],
        queueable_candidates=[dict(VOODOO_API), dict(unique)],
    )
    deps = DiscoveryRunDeps(
        timeout_s=5,
        top_n=10,
        preset_name="test",
        mode="dynamic",
        include_web_search=False,
        effective_config={},
        thresholds={},
        run_id="run-1",
        started_at="2026-12-12T11:59:00+00:00",
        run_started_mono=time.perf_counter(),
        fetcher=None,
        top_cap_bypassed=False,
        sheet_static_probe_cap_bypassed=False,
        queue_domain_cap=10,
        queue_adapter_caps={},
        url_patch_manifest_path=tmp_path / "patches.json",
        url_patch_manifest_enabled=False,
    )
    staged: dict[str, Any] = {}

    class Root:
        DEFAULT_APPROVAL_STATE_PATH = tmp_path / "source-approval-state.json"

        def emit_log(self, message: str) -> None:
            return None

        def _discovery_report_write_path(self) -> Path:
            return tmp_path / "source-discovery-report.json"

        def save_json_atomic(self, path: Path, payload: Any) -> None:
            return None

        def apply_discovery_approval_to_authority(self, **kwargs: Any) -> Any:
            staged["pending"] = kwargs["pending_rows"]
            return (
                {"active": [dict(VOOODOO_BOARD)], "pending": staged["pending"], "rejected": []},
                0,
                "json",
            )

    state.write_progress_report = mock.Mock()  # type: ignore[method-assign]
    root = Root()
    with (
        mock.patch.object(orchestrator_finalize, "root", root),
        mock.patch.object(orchestrator_finalize, "build_m5_strategic_backlog", lambda **_: {}),
        mock.patch.object(
            orchestrator_finalize, "build_candidate_review_payload", lambda *_, **__: {}
        ),
    ):
        report = finalize_run(deps=deps, state=state)

    assert report["summary"]["registryWriteDedupeCount"] == 1
    assert report["summary"]["registryWriteDedupeByState"] == {"active": 1}
    assert report["registryWriteDedupe"]["duplicateCount"] == 1
    assert [row["id"] for row in staged["pending"]] == [unique["id"]]


def test_find_board_duplicate_can_exclude_the_row_itself() -> None:
    matched, bucket = find_board_duplicate(
        VOODOO_API,
        active_rows=[],
        pending_rows=[{**VOODOO_API, "studio": "Same row"}],
        exclude_ids=[VOODOO_API["id"]],
    )
    assert matched is None
    assert bucket == ""
