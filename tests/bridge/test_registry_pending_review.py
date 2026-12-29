"""Rule 5: pending duplicate chains, exact-duplicate blocks, and probe evidence."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest import mock

from src.bridge.registry_service import RegistryPaths, RegistryService
from src.bridge.routes.post_routes_admin import handle_post
from src.source_registry_board_identity import board_identity
from src.source_registry_identity import source_identity, unique_sources
from src.source_registry_review import (
    apply_pending_review_annotations,
    build_pending_review_index,
    probe_evidence,
)
from tests.helpers.bridge_api import FakeHandler
from tests.helpers.inline_bridge_builders import (
    make_bridge_test_registry_pending_review_101,
    make_bridge_test_registry_pending_review_323,
    make_bridge_test_registry_pending_review_356,
)
from tests.helpers.json_files import load_json_object_copy

DIGITAL_LEGENDS_APEX = {
    "id": "static:listing_url:https://digital-legends.com/jobs",
    "name": "Digital Legends",
    "adapter": "static",
    "listing_url": "https://digital-legends.com/jobs",
    "lastProbedAt": "2026-01-02T10:00:00+00:00",
    "lastProbeStatus": "ok",
    "jobsFound": 4,
    "discoveryMethod": "seed",
}
DIGITAL_LEGENDS_CAREERS = {
    "id": "static:listing_url:https://careers.digital-legends.com/jobs",
    "name": "Digital Legends Careers",
    "adapter": "static",
    "listing_url": "https://careers.digital-legends.com/jobs",
}
MICROSOFT_ENGINEERING = {
    "id": "static:listing_url:https://careers.microsoft.com/us/en/search?query=engineering",
    "name": "Microsoft engineering",
    "adapter": "static",
    "listing_url": "https://careers.microsoft.com/us/en/search?query=engineering",
}
MICROSOFT_DESIGN = {
    "id": "static:listing_url:https://careers.microsoft.com/us/en/search?query=design",
    "name": "Microsoft design",
    "adapter": "static",
    "listing_url": "https://careers.microsoft.com/us/en/search?query=design",
}
LEVER_PRIMARY = {
    "id": "lever:account:digital-legends",
    "name": "Digital Legends (Lever)",
    "adapter": "lever",
    "account": "digital-legends",
}
LEVER_DUPLICATE = {
    "id": "lever:account:digital-legends-board",
    "name": "Digital Legends board (Lever)",
    "adapter": "lever",
    "account": "digital-legends",
}
WORKDAY_BOARD = {
    "id": "workday:listing_url:https://meowwolf.wd1.myworkdayjobs.com/MeowWolf",
    "name": "Meow Wolf (Workday)",
    "adapter": "workday",
    "listing_url": "https://meowwolf.wd1.myworkdayjobs.com/MeowWolf",
}
WORKDAY_API = {
    "id": "workday:api_url:https://meowwolf.wd1.myworkdayjobs.com/wday/cxs/meowwolf/MeowWolf/jobs",
    "name": "Meow Wolf (Workday API)",
    "adapter": "workday",
    "api_url": "https://meowwolf.wd1.myworkdayjobs.com/wday/cxs/meowwolf/MeowWolf/jobs",
}
HIDDEN_DEFERRED = {
    "id": "static:listing_url:https://hidden.example/jobs",
    "name": "Hidden Deferred",
    "adapter": "static",
    "listing_url": "https://hidden.example/jobs",
    "hiddenFromDefault": True,
    "deferred": True,
    "lastProbedAt": "2026-01-02T10:00:00+00:00",
    "lastProbeStatus": "ok",
    "jobsFound": 0,
}


def _index(rows: list[dict[str, Any]]):
    return build_pending_review_index(
        {"pending": [dict(row) for row in rows], "active": [], "rejected": []}
    )


def test_static_root_domain_chains_apex_and_careers_without_merging() -> None:
    index = _index([DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS])

    first = index.annotations[DIGITAL_LEGENDS_APEX["id"]]
    second = index.annotations[DIGITAL_LEGENDS_CAREERS["id"]]
    assert first["duplicateChain"]["signal"] == "same_root_domain"
    assert first["duplicateChain"]["chainId"] == second["duplicateChain"]["chainId"]
    assert first["duplicateChain"]["memberCount"] == 2
    assert {
        member["id"] for member in first["duplicateChain"]["members"]
    } == make_bridge_test_registry_pending_review_101(DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS)
    assert board_identity(DIGITAL_LEGENDS_APEX) != board_identity(DIGITAL_LEGENDS_CAREERS)
    assert index.exact_duplicate_count == 0


def test_two_microsoft_pages_are_chained_not_merged() -> None:
    index = _index([MICROSOFT_ENGINEERING, MICROSOFT_DESIGN])

    engineering = index.annotations[MICROSOFT_ENGINEERING["id"]]
    design = index.annotations[MICROSOFT_DESIGN["id"]]
    assert engineering["duplicateChain"]["chainId"] == design["duplicateChain"]["chainId"]
    assert engineering["duplicateChain"]["signal"] == "same_root_domain"
    assert engineering["duplicateChain"]["memberCount"] == 2
    assert board_identity(MICROSOFT_ENGINEERING) != board_identity(MICROSOFT_DESIGN)
    assert index.exact_duplicate_count == 0


def test_last_attempt_orders_offsets_in_utc() -> None:
    evidence = probe_evidence(
        {
            "lastProbedAt": "2026-01-02T10:00:00+02:00",
            "lastFetchedAt": "2026-01-02T09:00:00+00:00",
        }
    )

    assert evidence["lastAttemptAt"] == "2026-01-02T09:00:00+00:00"
    assert evidence["attemptKind"] == "fetch"


def test_workday_board_and_cxs_api_chain_as_one_tenant() -> None:
    index = _index([WORKDAY_BOARD, WORKDAY_API])

    board = index.annotations[WORKDAY_BOARD["id"].lower()]
    api = index.annotations[WORKDAY_API["id"].lower()]
    assert board["duplicateChain"]["signal"] == "same_adapter_tenant"
    assert board["duplicateChain"]["label"] == "workday:meowwolf.wd1:meowwolf"
    assert board["duplicateChain"]["chainId"] == api["duplicateChain"]["chainId"]
    assert api["approvalBlocked"] is True
    assert board["duplicateChain"]["approvableMemberCount"] == 1


def test_provider_adapter_tenant_chains_and_marks_the_exact_duplicate() -> None:
    index = _index([LEVER_PRIMARY, LEVER_DUPLICATE])

    primary = index.annotations[LEVER_PRIMARY["id"]]
    duplicate = index.annotations[LEVER_DUPLICATE["id"]]
    assert primary["duplicateChain"]["signal"] == "same_adapter_tenant"
    assert primary["duplicateChain"]["label"] == "lever:digital-legends"
    assert duplicate["approvalBlocked"] is True
    assert duplicate["approvalBlockReason"] == "exact_duplicate"
    assert duplicate["exactDuplicateOfSourceId"] == LEVER_PRIMARY["id"]
    assert duplicate["exactDuplicateOfState"] == "pending"
    assert primary["duplicateChain"]["approvableMemberCount"] == 1
    assert primary["duplicateChain"]["exactDuplicateCount"] == 1


def test_never_fetched_rows_say_so_and_fetched_rows_carry_evidence() -> None:
    index = _index([DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS])

    never = index.annotations[DIGITAL_LEGENDS_CAREERS["id"]]["probeEvidence"]
    probed = index.annotations[DIGITAL_LEGENDS_APEX["id"]]["probeEvidence"]
    assert never["neverFetched"] is True
    assert never["hasEvidence"] is False
    assert never["lastAttemptAt"] == ""
    assert probed["neverFetched"] is False
    assert probed["lastAttemptAt"] == DIGITAL_LEGENDS_APEX["lastProbedAt"]
    assert probed["jobsFound"] == 4
    assert probed["source"] == "discovery"


def test_provenance_reports_manual_actor_and_ignores_adapter_detection() -> None:
    manual = {
        "id": "static:listing_url:https://manual.example/jobs",
        "name": "Manual Studio",
        "adapter": "static",
        "listing_url": "https://manual.example/jobs",
        "discoveryMethod": "manual",
        "manualAddedAt": "2026-01-02T10:00:00+00:00",
        "manualAddedBy": "operator-a",
    }
    detected_only = {
        "id": "lever:account:detected",
        "name": "Detected Studio",
        "adapter": "lever",
        "account": "detected",
        "detectedProviderFamily": "lever",
    }

    index = _index([manual, detected_only])

    manual_evidence = index.annotations[manual["id"]]["probeEvidence"]
    detected_evidence = index.annotations[detected_only["id"]]["probeEvidence"]
    assert manual_evidence["source"] == "admin"
    assert manual_evidence["sourceDetail"] == "operator-a"
    assert detected_evidence["source"] == "unknown"


def test_review_index_scans_each_active_and_pending_row_once() -> None:
    active = [
        {
            "id": f"active-{index}",
            "name": f"Active {index}",
            "adapter": "static",
            "listing_url": f"https://active-{index}.example/jobs",
        }
        for index in range(120)
    ]
    pending = [
        {
            "id": f"pending-{index}",
            "name": f"Pending {index}",
            "adapter": "static",
            "listing_url": f"https://pending-{index}.example/jobs",
        }
        for index in range(80)
    ]
    with mock.patch("src.source_registry_review.board_identity", wraps=board_identity) as checked:
        index = build_pending_review_index({"pending": pending, "active": active, "rejected": []})

    assert checked.call_count == len(active) + len(pending)
    assert index.pending_count == 80
    assert index.exact_duplicate_count == 0


def test_annotations_do_not_drop_existing_payload_fields() -> None:
    index = _index([DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS])

    rows = apply_pending_review_annotations(
        [dict(DIGITAL_LEGENDS_APEX), dict(DIGITAL_LEGENDS_CAREERS)], index
    )

    assert rows[0]["name"] == DIGITAL_LEGENDS_APEX["name"]
    assert rows[0]["probeEvidence"]["jobsFound"] == 4
    assert rows[1]["duplicateChain"]["memberCount"] == 2
    assert "approvalBlocked" in rows[1]


def test_review_index_counts_hidden_and_deferred_pending_rows() -> None:
    def pending_row(name: str, **extra: Any) -> dict[str, Any]:
        return {
            "id": f"static:listing_url:https://{name}.example/jobs",
            "name": name,
            "adapter": "static",
            "listing_url": f"https://{name}.example/jobs",
            **extra,
        }

    rows = [
        pending_row("visible"),
        pending_row("hidden-flag", hiddenFromDefault=True),
        pending_row("hidden-state", candidateState="hidden"),
        pending_row("deferred-flag", deferred=True),
        pending_row("defer-reason", deferReason="adapter_cap"),
        pending_row("defer-first", firstDeferredAt="2026-01-02T10:00:00+00:00"),
        pending_row("defer-last", lastDeferredAt="2026-01-02T10:00:00+00:00"),
        pending_row("defer-count", deferCount=1),
        pending_row("hidden-deferred", hiddenFromDefault=True, deferred=True),
    ]
    index = _index(rows)

    assert index.hidden_count == 3
    assert index.deferred_count == 6
    assert index.summary_counts()["hiddenPendingCount"] == 3
    assert index.summary_counts()["deferredPendingCount"] == 6


def test_compact_table_payload_adds_chain_and_evidence_fields(tmp_path: Path) -> None:
    service = RegistryService(
        paths=RegistryPaths(
            active=tmp_path / "active.json",
            pending=tmp_path / "pending.json",
            rejected=tmp_path / "rejected.json",
        ),
        default_active=[],
        normalize_manual_static=lambda row: row,
    )
    state = {
        "active": [],
        "pending": [
            dict(DIGITAL_LEGENDS_APEX),
            dict(DIGITAL_LEGENDS_CAREERS),
            dict(HIDDEN_DEFERRED),
        ],
        "rejected": [],
    }
    with (
        mock.patch.object(service, "_authority_mode", return_value="json"),
        mock.patch.object(service, "_json_table_state", return_value=state),
    ):
        payload = service.get_compact_table_payload(
            buckets=["pending"], limit_per_bucket=10, include_hidden_pending=True
        )

    summary = payload["summary"]
    assert summary["pendingCount"] == 3
    assert summary["pendingChainCount"] == 1
    assert summary["pendingChainRowCount"] == 2
    assert summary["pendingExactDuplicateCount"] == 0
    assert summary["pendingWithoutFetchEvidenceCount"] == 1
    assert summary["hiddenPendingCount"] == 1
    assert summary["deferredPendingCount"] == 1
    rows = {row["id"]: row for row in payload["sources"]["pending"]}
    assert rows[DIGITAL_LEGENDS_APEX["id"]]["probeEvidence"]["jobsFound"] == 4
    assert rows[DIGITAL_LEGENDS_CAREERS["id"]]["probeEvidence"]["neverFetched"] is True
    assert rows[DIGITAL_LEGENDS_CAREERS["id"]]["duplicateChain"]["signal"] == "same_root_domain"


class _ReviewApi:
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


def test_chain_approve_touches_every_approvable_member(tmp_path: Path) -> None:
    api = _ReviewApi(
        tmp_path,
        make_bridge_test_registry_pending_review_356(
            dict, DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS
        ),
    )
    handler = FakeHandler()
    index = _index([DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS])
    chain_id = index.annotations[DIGITAL_LEGENDS_APEX["id"]]["duplicateChain"]["chainId"]

    assert handle_post(
        handler,
        api=api,  # type: ignore[arg-type]
        path="/registry/approve-chain",
        payload={"chainId": chain_id},
    )

    sent = handler.sent[-1]
    assert sent["status"] == 200
    assert sent["payload"]["approved"] == 2
    assert sent["payload"]["chainMemberCount"] == 2
    assert sent["payload"]["skippedExactDuplicateCount"] == 0
    assert api.state["pending"] == []
    assert {
        row["id"] for row in api.state["active"]
    } == make_bridge_test_registry_pending_review_101(DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS)


def test_chain_approve_skips_an_exact_duplicate_member(tmp_path: Path) -> None:
    api = _ReviewApi(
        tmp_path,
        {
            "active": [],
            "pending": [dict(LEVER_PRIMARY), dict(LEVER_DUPLICATE)],
            "rejected": [],
        },
    )
    handler = FakeHandler()
    index = _index([LEVER_PRIMARY, LEVER_DUPLICATE])
    chain_id = index.annotations[LEVER_PRIMARY["id"]]["duplicateChain"]["chainId"]

    assert handle_post(
        handler,
        api=api,  # type: ignore[arg-type]
        path="/registry/approve-chain",
        payload={"chainId": chain_id},
    )

    sent = handler.sent[-1]["payload"]
    assert sent["approved"] == 1
    assert sent["chainMemberCount"] == 2
    assert sent["skippedExactDuplicateCount"] == 1
    assert [row["id"] for row in api.state["active"]] == [LEVER_PRIMARY["id"]]
    assert [row["id"] for row in api.state["pending"]] == [LEVER_DUPLICATE["id"]]


def test_chain_reject_touches_every_member(tmp_path: Path) -> None:
    api = _ReviewApi(
        tmp_path,
        make_bridge_test_registry_pending_review_356(
            dict, DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS
        ),
    )
    handler = FakeHandler()
    index = _index([DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS])
    chain_id = index.annotations[DIGITAL_LEGENDS_APEX["id"]]["duplicateChain"]["chainId"]

    assert handle_post(
        handler,
        api=api,  # type: ignore[arg-type]
        path="/registry/reject-chain",
        payload={"chainId": chain_id},
    )

    sent = handler.sent[-1]["payload"]
    assert sent["rejected"] == 2
    assert sent["chainMemberCount"] == 2
    assert api.state["pending"] == []
    assert {
        row["id"] for row in api.state["rejected"]
    } == make_bridge_test_registry_pending_review_101(DIGITAL_LEGENDS_APEX, DIGITAL_LEGENDS_CAREERS)
