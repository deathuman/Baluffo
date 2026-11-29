"""The fetch report names the build that wrote it."""

from __future__ import annotations

import pytest

from src.bridge.report_normalizer import normalize_fetch_report_contract
from src.jobs.common.contracts_fetch_report import normalize_fetch_report_payload


def test_writer_stamps_the_running_app_version(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "0.0.0-test")

    payload = normalize_fetch_report_payload({"runId": "run-1"})

    assert payload["appVersion"] == "0.0.0-test"


def test_recorded_app_version_survives_renormalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Reading a stored artifact must not restamp it with the current build.
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "0.0.0-test")

    payload = normalize_fetch_report_payload({"runId": "run-1", "appVersion": "0.3.001"})

    assert payload["appVersion"] == "0.3.001"


def test_app_version_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BALUFFO_APP_VERSION_OVERRIDE", "v" * 500)

    assert len(normalize_fetch_report_payload({})["appVersion"]) == 64


def test_bridge_normalizer_preserves_the_recorded_app_version() -> None:
    assert normalize_fetch_report_contract({"appVersion": "0.3.070"})["appVersion"] == "0.3.070"
    assert normalize_fetch_report_contract({})["appVersion"] == ""
