from __future__ import annotations

import pytest

from src.jobs.adapters import static_sources


def test_static_source_registry_reads_the_leaf_entries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        {
            "name": "Leaf Static",
            "studio": "Leaf Static",
            "adapter": "static",
            "pages": [],
            "enabledByDefault": True,
        }
    ]
    calls: list[str] = []

    def leaf_registry_entries(adapter: str) -> list[dict]:
        calls.append(adapter)
        return rows

    monkeypatch.setattr(static_sources, "registry_entries", leaf_registry_entries)

    result = static_sources.run_static_studio_pages_source(
        fetch_text=lambda _url, _timeout_s: "",
        timeout_s=5,
        retries=0,
        backoff_s=0,
    )

    assert result == []
    assert calls == ["static"]


def test_static_source_registry_does_not_swallow_leaf_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_registry_entries(_adapter: str) -> list[dict]:
        raise RuntimeError("unexpected registry leaf bug")

    monkeypatch.setattr(static_sources, "registry_entries", fail_registry_entries)

    with pytest.raises(RuntimeError, match="unexpected registry leaf bug"):
        static_sources.run_static_studio_pages_source(
            fetch_text=lambda _url, _timeout_s: "",
            timeout_s=5,
            retries=0,
            backoff_s=0,
        )
