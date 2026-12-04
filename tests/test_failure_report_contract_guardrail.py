"""Freeze the failed payload's own keys, so a reducer cannot drop one quietly.

The failure payload is assembled by hand in
``build_failed_pipeline_report_payload``: its summary literals and its
``outputs.changed`` map are written out one key at a time, and a key that
disappears takes a claim with it — a failed report that stops naming the run
whose feed it kept, or that stops saying what it replaced, is the defect this
plan exists to fix. Reading the checked-out writer with ``ast`` catches that
before a push, without importing the module or building a payload.

A key added on purpose updates the frozen set in the same commit. That is the
ratchet: the list is the whole check, so a shrinking payload fails until the
list moves with it.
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


def _dict_items(node: ast.AST) -> dict[str, ast.AST]:
    """The literal string keys of a dict display, mapped to their values."""
    if not isinstance(node, ast.Dict):
        return {}
    return {
        str(key.value): value
        for key, value in zip(node.keys, node.values, strict=True)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }


def _builder_function(source: str) -> ast.FunctionDef:
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.FunctionDef) and node.name == (
            "build_failed_pipeline_report_payload"
        ):
            return node
    raise AssertionError(
        "src/jobs/finalize_failure_report.py no longer defines "
        "build_failed_pipeline_report_payload, so this guard cannot read its keys"
    )


def _payload_call(builder: ast.FunctionDef) -> ast.Call:
    for node in ast.walk(builder):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "normalize_fetch_report_payload"
        ):
            return node
    raise AssertionError(
        "build_failed_pipeline_report_payload no longer normalizes its payload through "
        "normalize_fetch_report_payload, so this guard cannot read its keys"
    )


def _summary_literal_keys(builder: ast.FunctionDef) -> frozenset[str]:
    for node in ast.walk(builder):
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name) and target.id == "summary":
            return frozenset(_dict_items(node.value))
    raise AssertionError(
        "build_failed_pipeline_report_payload no longer assigns its summary literal, "
        "so this guard cannot read its keys"
    )


def _payload_key_sets(source: str) -> tuple[frozenset[str], frozenset[str]]:
    builder = _builder_function(source)
    call = _payload_call(builder)
    assert call.args, "the failed payload builder no longer passes its payload positionally"
    payload = _dict_items(call.args[0])
    summary_ref = payload["summary"]
    assert isinstance(summary_ref, ast.Name) and summary_ref.id == "summary", (
        "the failed payload no longer ships the summary literal this guard freezes"
    )
    outputs = _dict_items(payload["outputs"])
    changed = _dict_items(outputs["changed"])
    return _summary_literal_keys(builder), frozenset(changed)


def test_the_failed_payload_keeps_its_frozen_key_sets() -> None:
    summary_keys, changed_keys = _payload_key_sets(WRITER.read_text(encoding="utf-8"))

    assert summary_keys == SUMMARY_KEYS, (
        "the failed payload's summary keys changed: "
        f"dropped={sorted(SUMMARY_KEYS - summary_keys)} "
        f"added={sorted(summary_keys - SUMMARY_KEYS)} — restore the key, or move the "
        "frozen set in the same commit if the change is intended"
    )
    assert changed_keys == CHANGED_KEYS, (
        "the failed payload's outputs.changed keys changed: "
        f"dropped={sorted(CHANGED_KEYS - changed_keys)} "
        f"added={sorted(changed_keys - CHANGED_KEYS)} — the completed payload emits all "
        "four, so a failed one must too"
    )


def test_a_key_that_disappears_from_the_writer_would_fail_the_frozen_sets() -> None:
    summary_keys, changed_keys = _payload_key_sets(_DROPPED_KEY_SOURCE)

    assert summary_keys != SUMMARY_KEYS
    assert changed_keys != CHANGED_KEYS
