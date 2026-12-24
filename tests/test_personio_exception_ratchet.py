from __future__ import annotations

from pathlib import Path
from unittest import mock

import pytest

from src.jobs.adapters import provider_personio


def test_personio_expected_source_failure_remains_adapter_error() -> None:
    source_rows = [
        {
            "name": "InnoGames (Personio)",
            "studio": "InnoGames",
            "adapter": "personio",
            "feed_url": "https://innogames.jobs.personio.de/xml",
            "enabledByDefault": True,
        }
    ]

    diagnostics: dict[str, dict] = {}
    with (
        mock.patch.object(
            provider_personio,
            "DISCOVERY_FEED_RECHECK_QUEUE_PATH",
            Path(".tmp") / "personio-exception-ratchet-queue.json",
        ),
        mock.patch.object(
            provider_personio,
            "set_source_diagnostics",
            side_effect=lambda name, **kwargs: diagnostics.setdefault(name, kwargs),
        ),
    ):
        rows = provider_personio.run_personio_sources_source(
            fetch_text=lambda _url, _timeout: (_ for _ in ()).throw(
                RuntimeError("HTTP 429 for https://innogames.jobs.personio.de/xml")
            ),
            timeout_s=5,
            retries=0,
            backoff_s=0,
            registry_entries_fn=lambda _adapter: source_rows,
        )

    assert rows == []
    diagnostic = diagnostics["personio_sources"]
    detail = diagnostic["details"][0]
    assert detail["status"] == "error"
    assert "HTTP 429" in detail["error"]
    assert detail["classification"] == "rate_limited"
    assert detail["keptCount"] == 0
    assert any("HTTP 429" in item for item in diagnostic["partial_errors"])


def test_personio_unexpected_runtime_failure_propagates() -> None:
    source_rows = [
        {
            "name": "InnoGames (Personio)",
            "studio": "InnoGames",
            "adapter": "personio",
            "feed_url": "https://innogames.jobs.personio.de/xml",
            "enabledByDefault": True,
        }
    ]

    with mock.patch.object(
        provider_personio,
        "parse_personio_feed_xml",
        side_effect=RuntimeError("unexpected personio parser bug"),
    ):
        with pytest.raises(RuntimeError, match="unexpected personio parser bug"):
            provider_personio.run_personio_sources_source(
                fetch_text=lambda _url, _timeout: "<workzag-jobs />",
                timeout_s=5,
                retries=0,
                backoff_s=0,
                registry_entries_fn=lambda _adapter: source_rows,
            )
