"""The retirement gate: no evidence, no retirement.

The plan's standing rule is not to retire a board without saying so, and the costliest
direction for the decision to err in is retiring a live board -- the Bungie rebrand is
what that looked like when it was guessed. So the transition itself refuses without the
terminal classification, the terminal board-root probe and the passing control, and these
tests pin each refusal.
"""

from __future__ import annotations

import pytest

from src.source_discovery.redirect_classification import SITE_GONE
from src.source_registry_state import (
    REGISTRY_REASON_EVIDENCE_GATED_RETIRE,
    REGISTRY_STATE_REJECTED,
    RETIRE_PROBE_TERMINAL_CLASSIFICATION,
    RETIRE_TERMINAL_CLASSIFICATION,
)
from tools.coverage_retire import transition_registry_to_retired

_EVIDENCE = {"terminal": True, "control_ok": True}


def _row() -> dict[str, object]:
    return {
        "id": "static:listing_url:https://dead.example/jobs",
        "adapter": "static",
        "registryState": "active",
    }


def test_the_terminal_classification_is_the_redirect_modules_own() -> None:
    """The literal is duplicated to avoid an import cycle; this pins the two together."""
    assert RETIRE_TERMINAL_CLASSIFICATION == SITE_GONE


def test_a_full_evidence_set_retires_the_row() -> None:
    retired = transition_registry_to_retired(
        _row(), classification=SITE_GONE, probe=_EVIDENCE, actor="test-actor"
    )
    assert retired["registryState"] == REGISTRY_STATE_REJECTED
    assert retired["stateChangedBy"] == "test-actor"
    assert retired["quarantineReason"] == REGISTRY_REASON_EVIDENCE_GATED_RETIRE


@pytest.mark.parametrize(
    "classification",
    ["site_rebranded", "platform_migration", "insecure_downgrade", "unparseable_redirect", ""],
)
def test_a_non_terminal_classification_refuses(classification: str) -> None:
    with pytest.raises(ValueError, match="not"):
        transition_registry_to_retired(
            _row(), classification=classification, probe=_EVIDENCE, actor="test-actor"
        )


def test_a_live_board_root_refuses() -> None:
    with pytest.raises(ValueError, match="terminal"):
        transition_registry_to_retired(
            _row(),
            classification=SITE_GONE,
            probe={"terminal": False, "control_ok": True},
            actor="test-actor",
        )


def test_a_failed_control_refuses() -> None:
    """A probe whose control failed proves nothing about the candidate."""
    with pytest.raises(ValueError, match="control"):
        transition_registry_to_retired(
            _row(),
            classification=SITE_GONE,
            probe={"terminal": True, "control_ok": False},
            actor="test-actor",
        )


# --- the probe-verified shape: 404 at both endpoints ----------------------------------


def _endpoint_evidence(*statuses: int) -> dict[str, object]:
    urls = ("https://dead.example/", "https://dead.example/jobs")
    return {
        "terminal": True,
        "control_ok": True,
        "endpoints": [
            {"url": url, "status": status} for url, status in zip(urls, statuses, strict=False)
        ],
    }


def test_a_two_endpoint_404_retires_the_row() -> None:
    """A dead slug with a live host is not a redirect, and not a reason to borrow one's name."""
    retired = transition_registry_to_retired(
        _row(),
        classification=RETIRE_PROBE_TERMINAL_CLASSIFICATION,
        probe=_endpoint_evidence(404, 410),
        actor="test-actor",
    )
    assert retired["registryState"] == REGISTRY_STATE_REJECTED
    assert retired["quarantineReason"] == REGISTRY_REASON_EVIDENCE_GATED_RETIRE


def test_one_endpoint_is_not_a_board_gone_verdict() -> None:
    """One 404 is what a wrong adapter endpoint looks like on a healthy board."""
    with pytest.raises(ValueError, match="both"):
        transition_registry_to_retired(
            _row(),
            classification=RETIRE_PROBE_TERMINAL_CLASSIFICATION,
            probe={
                "terminal": True,
                "control_ok": True,
                "endpoints": [{"url": "https://dead.example/", "status": 404}],
            },
            actor="test-actor",
        )


def test_an_endpoint_that_still_answers_is_not_terminal() -> None:
    with pytest.raises(ValueError, match="404/410"):
        transition_registry_to_retired(
            _row(),
            classification=RETIRE_PROBE_TERMINAL_CLASSIFICATION,
            probe=_endpoint_evidence(404, 200),
            actor="test-actor",
        )


def test_a_probe_verified_retirement_still_needs_the_control() -> None:
    with pytest.raises(ValueError, match="control"):
        transition_registry_to_retired(
            _row(),
            classification=RETIRE_PROBE_TERMINAL_CLASSIFICATION,
            probe={**_endpoint_evidence(404, 404), "control_ok": False},
            actor="test-actor",
        )
