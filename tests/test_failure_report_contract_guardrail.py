"""Freeze the failed payload's own keys, so a reducer cannot drop one quietly.

``build_failed_pipeline_report_payload`` writes its summary and its
``outputs.changed`` map out one key at a time, and a key that disappears takes
a claim with it — a failed report that stops saying what it replaced, or that
stops naming the run whose feed it kept. Reading the checked-out writer with
``ast`` catches that before a push, without importing the module.

A key added on purpose updates the frozen set in the same commit. That is the
ratchet: the frozen sets are the whole check, so a shrinking payload fails
until they move with it.
"""

from __future__ import annotations

import ast
from pathlib import Path

WRITER = Path(__file__).resolve().parents[1] / "src" / "jobs" / "finalize_failure_report.py"

SUMMARY_KEYS = frozenset(
    {
        "candidateCount",
        "outputCount",
        "publishedOutputUnchanged",
        "error",
        "errorCode",
        "errorReason",
    }
)

CHANGED_KEYS = frozenset(
    {
        "json",
        "lightJson",
        "availabilityHistory",
        "availabilitySweepPlan",
    }
)

_DROPPED_KEY_SOURCE = """
def build_failed_pipeline_report_payload():
    summary = {"outputCount": 0, "publishedOutputUnchanged": True}
    report_payload = _pf.normalize_fetch_report_payload(
        {
            "summary": summary,
            "outputs": {"changed": {"json": False}},
        }
    )
    return report_payload
"""


def _literal_string_keys(node: ast.AST) -> frozenset[str]:
    """The literal string keys of a dict display (unpackings are skipped)."""
    if not isinstance(node, ast.Dict):
        return frozenset()
    return frozenset(
        key.value
        for key in node.keys
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    )


def _dict_items(node: ast.AST) -> dict[str, ast.AST]:
    if not isinstance(node, ast.Dict):
        return {}
    return {
        str(key.value): value
        for key, value in zip(node.keys, node.values, strict=True)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }


def _payload_key_sets(source: str) -> tuple[frozenset[str], frozenset[str]]:
    """The summary and ``outputs.changed`` key sets the failed payload ships."""
    builder = next(
        (
            node
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.FunctionDef)
            and node.name == "build_failed_pipeline_report_payload"
        ),
        None,
    )
    assert builder is not None, "build_failed_pipeline_report_payload is gone"
    summary_keys: frozenset[str] = frozenset()
    payload: dict[str, ast.AST] = {}
    for node in ast.walk(builder):
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id == "summary":
                summary_keys = _literal_string_keys(node.value)
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "normalize_fetch_report_payload"
        ):
            assert node.args, "the failed payload is no longer passed positionally"
            payload = _dict_items(node.args[0])
    summary_ref = payload.get("summary")
    assert isinstance(summary_ref, ast.Name) and summary_ref.id == "summary", (
        "the failed payload no longer ships the summary literal this guard freezes"
    )
    outputs = _dict_items(payload.get("outputs", ast.Dict(keys=[], values=[])))
    assert "changed" in outputs, "the failed payload no longer ships outputs.changed"
    return summary_keys, _literal_string_keys(outputs["changed"])


def test_the_failed_payload_keeps_its_frozen_key_sets() -> None:
    summary_keys, changed_keys = _payload_key_sets(WRITER.read_text(encoding="utf-8"))

    assert summary_keys == SUMMARY_KEYS, (
        f"summary dropped={sorted(SUMMARY_KEYS - summary_keys)} "
        f"added={sorted(summary_keys - SUMMARY_KEYS)}"
    )
    assert changed_keys == CHANGED_KEYS, (
        f"outputs.changed dropped={sorted(CHANGED_KEYS - changed_keys)} "
        f"added={sorted(changed_keys - CHANGED_KEYS)}"
    )


def test_a_key_that_disappears_from_the_writer_would_fail_the_frozen_sets() -> None:
    summary_keys, changed_keys = _payload_key_sets(_DROPPED_KEY_SOURCE)

    assert summary_keys != SUMMARY_KEYS
    assert changed_keys != CHANGED_KEYS
