"""Identity of the run whose published feed an empty run preserved.

AI boundary owns: bounded reads of a terminal fetch report's top-level identity
and the preserved-run chain carried by its compact summary sidecar.
AI boundary implement in: this leaf for the read; pipeline setup captures it
before its first progress write replaces the previous terminal report, and the
finalize summary carries it to the terminal line and sidecar.
AI boundary search before contracts: fetch report summary sidecar writers and
``tests/test_pipeline_run_setup.py``.
AI boundary verify: focused pipeline setup/finalize tests plus repo guardrails.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.jobs.text_utils import clean_text
from src.shared.fetch_report_progress import (
    FETCH_CANCELED_STATUSES,
    fetch_summary_is_failed,
    fetch_summary_is_terminal_success,
)
from src.shared.json_io import read_json_object
from src.shared.json_shapes import as_json_object
from src.shared.partial_json import decode_json_span, read_json_prefix, top_level_json_field_spans

FETCH_REPORT_SUMMARY_NAME = "jobs-fetch-report-summary.json"
# The report's summary sits after its top-level identity and is the durable
# preserve record written with the terminal report; give it the same bounded
# scan budget the bridge uses for a report prefix.
_REPORT_SCAN_MAX_BYTES = 1024 * 1024


def _report_record(report_path: Path) -> tuple[dict[str, str], dict[str, Any]]:
    """Read the run identity and summary from a bounded report prefix."""
    text = read_json_prefix(report_path, max_bytes=_REPORT_SCAN_MAX_BYTES)
    if not text:
        return {}, {}
    spans = top_level_json_field_spans(text)
    if not spans:
        return {}, {}
    identity = {
        "runId": clean_text(decode_json_span(text, spans, "runId", "")),
        "startedAt": clean_text(decode_json_span(text, spans, "startedAt", "")),
        "finishedAt": clean_text(decode_json_span(text, spans, "finishedAt", "")),
        "status": clean_text(decode_json_span(text, spans, "status", "")),
    }
    summary = as_json_object(decode_json_span(text, spans, "summary", {}))
    return identity, summary


def _identity(payload: dict[str, Any]) -> dict[str, str]:
    return {
        "runId": clean_text(payload.get("runId")),
        "startedAt": clean_text(payload.get("startedAt")),
        "finishedAt": clean_text(payload.get("finishedAt")),
    }


def _terminal_success(payload: dict[str, Any], summary: dict[str, Any] | None = None) -> bool:
    if not fetch_summary_is_terminal_success(payload):
        return False
    if summary is None:
        return True
    return not (
        fetch_summary_is_failed(summary)
        or clean_text(summary.get("status")).lower() in FETCH_CANCELED_STATUSES
    )


def _preserved_chain(summary: dict[str, Any]) -> dict[str, str] | None:
    """The chained original run, ``{}`` when unnamed, or None when not a preserve."""
    if summary.get("preservedPreviousOutput") is not True:
        return None
    run_id = clean_text(summary.get("preservedRunId"))
    if not run_id:
        # The feed came from an older run whose identity the sidecar does not
        # name; the empty run's own identity would be a lie.
        return {}
    return {
        "runId": run_id,
        "startedAt": clean_text(summary.get("preservedRunStartedAt")),
        "finishedAt": clean_text(summary.get("preservedRunFinishedAt")),
    }


def _unpublished_identity(
    report_summary: dict[str, Any],
    summary: dict[str, Any],
    sidecar: dict[str, Any],
) -> dict[str, str]:
    """Identity left by a report that did not publish (failed, canceled, shell)."""
    if report_summary.get("publishedOutputUnchanged") is False:
        # The merge replaced the published feed, so no earlier run's identity
        # describes it any more; a stale success sidecar would name the wrong
        # run.
        return {}
    # A failed or canceled run that never reached the commit left the feed
    # untouched and names the run whose output it preserved; after the failure
    # report replaced the success, that chain is the only record of the feed's
    # identity. A shell a bridge wrote instead carries it in the sidecar.
    for candidate_summary in (report_summary, summary):
        if candidate_summary.get("publishedOutputUnchanged") is True:
            chain = _preserved_chain(candidate_summary)
            if chain is not None:
                return chain
    # An unfinished shell (bridge launch or crashed run) did not publish the
    # feed; trust the last terminal success sidecar as the only remaining
    # record of the run that did.
    if _terminal_success(sidecar, summary):
        chain = _preserved_chain(summary)
        if chain is not None:
            return chain
        return _identity(sidecar)
    return {}


def read_preserved_run_identity(report_path: Path) -> dict[str, str]:
    """Identity of the run whose output an empty run preserved.

    The report on disk may be the previous terminal run, a failed run that kept
    the feed, or a fresh shell a bridge wrote before spawning this run. A failed
    record that names the run it preserved answers for the feed itself. The
    sidecar is the fallback record: use it when the report is an unfinished
    shell or a failed run, but only if the sidecar names a terminal success or
    itself a failed record that kept the feed. A preserve chain always wins
    over the run that merely carried the feed forward. Call this before a new
    run's progress writer replaces the terminal report.
    """
    report, report_summary = _report_record(report_path)
    sidecar = read_json_object(report_path.with_name(FETCH_REPORT_SUMMARY_NAME), {})
    summary = as_json_object(sidecar.get("summary"))
    report_run_id = clean_text(report.get("runId"))
    sidecar_run_id = clean_text(sidecar.get("runId"))
    sidecar_matches = not sidecar_run_id or not report_run_id or sidecar_run_id == report_run_id

    if _terminal_success(report):
        # The report summary is written with the report, so it survives a
        # missing or stale sidecar; the sidecar only fills in an unnamed legacy
        # chain. A longer chain always wins over the carrier run.
        report_chain = _preserved_chain(report_summary)
        if report_chain is not None:
            sidecar_chain = _preserved_chain(summary) if sidecar_matches else None
            return report_chain if report_chain.get("runId") else (sidecar_chain or report_chain)
        if not report_summary and sidecar_matches:
            # A legacy report without a summary leaves the sidecar as the only
            # preserve record for that run.
            sidecar_chain = _preserved_chain(summary)
            if sidecar_chain is not None:
                return sidecar_chain
        return _identity(report)

    return _unpublished_identity(report_summary, summary, sidecar)
