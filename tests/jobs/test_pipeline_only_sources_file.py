from __future__ import annotations

import argparse
from pathlib import Path
from typing import cast

import pytest

from src.jobs.interfaces import SourceLoader
from src.jobs.pipeline_cli import OnlySourcesSelectionError, _only_sources_selection


def _loaders() -> list[tuple[str, SourceLoader]]:
    return [(name, cast(SourceLoader, lambda **_: [])) for name in ("alpha", "beta", "gamma")]


def _args(*, comma: str = "", file: str = "") -> argparse.Namespace:
    return argparse.Namespace(only_sources=comma, only_sources_file=file)


def test_only_sources_file_selects_exact_loaders(tmp_path: Path) -> None:
    path = tmp_path / "retry-sources.txt"
    path.write_text("beta\nalpha\n", encoding="utf-8")

    selected, seed, exclusions, forced = _only_sources_selection(_args(file=str(path)), _loaders())

    assert [name for name, _loader in selected or []] == ["alpha", "beta"]
    assert seed is True
    assert forced is True
    assert [(row["name"], row["error"]) for row in exclusions] == [("gamma", "only_sources_filter")]


def test_only_sources_file_merges_with_inline_list(tmp_path: Path) -> None:
    path = tmp_path / "retry-sources.txt"
    path.write_text("beta\n", encoding="utf-8")

    selected, *_rest = _only_sources_selection(_args(comma="alpha", file=str(path)), _loaders())

    assert [name for name, _loader in selected or []] == ["alpha", "beta"]


def test_missing_only_sources_file_fails_loudly(tmp_path: Path) -> None:
    with pytest.raises(OnlySourcesSelectionError, match="Cannot read --only-sources-file"):
        _only_sources_selection(_args(file=str(tmp_path / "missing.txt")), _loaders())


def test_empty_only_sources_file_fails_loudly(tmp_path: Path) -> None:
    path = tmp_path / "empty-sources.txt"
    path.write_text("\n\n", encoding="utf-8")

    with pytest.raises(OnlySourcesSelectionError, match="listed no source loader names"):
        _only_sources_selection(_args(file=str(path)), _loaders())


def _provider_loaders(seen: dict[str, object]) -> list[tuple[str, SourceLoader]]:
    def greenhouse(**kwargs: object) -> list[object]:
        seen.update(kwargs)
        return []

    return [("greenhouse_boards", cast(SourceLoader, greenhouse))]


def test_board_selection_scopes_the_family_loader_to_one_host_and_tenant() -> None:
    seen: dict[str, object] = {}

    selected, seed, exclusions, forced = _only_sources_selection(
        _args(comma="greenhouse:job-boards.eu.greenhouse.io/kambi"),
        _provider_loaders(seen),
    )

    assert [name for name, _loader in selected or []] == ["greenhouse_boards"]
    assert seed is True
    assert forced is True
    assert exclusions == []
    loader = cast(SourceLoader, cast(list[tuple[str, SourceLoader]], selected)[0][1])
    assert loader(fetch_text=lambda _url, _timeout: "", timeout_s=5, retries=0, backoff_s=0.0) == []
    assert seen["board_keys"] == frozenset({"job-boards.eu.greenhouse.io/kambi"})


def test_board_selection_is_case_insensitive_and_keeps_the_host() -> None:
    seen: dict[str, object] = {}

    selected, *_rest = _only_sources_selection(
        _args(comma="Greenhouse:Job-Boards.EU.Greenhouse.IO/Kambi"),
        _provider_loaders(seen),
    )

    loader = cast(SourceLoader, cast(list[tuple[str, SourceLoader]], selected)[0][1])
    loader(fetch_text=lambda _url, _timeout: "", timeout_s=5, retries=0, backoff_s=0.0)
    assert seen["board_keys"] == frozenset({"job-boards.eu.greenhouse.io/kambi"})


def test_board_selection_accepts_several_boards_and_merges_with_loader_names() -> None:
    seen: dict[str, object] = {}
    loaders = _provider_loaders(seen) + [("alpha", cast(SourceLoader, lambda **_: []))]

    selected, *_rest = _only_sources_selection(
        _args(
            comma=(
                "alpha,greenhouse:job-boards.greenhouse.io/guerrilla-games,"
                "greenhouse:job-boards.eu.greenhouse.io/kambi"
            )
        ),
        loaders,
    )

    assert [name for name, _loader in selected or []] == ["greenhouse_boards", "alpha"]
    loader = cast(SourceLoader, cast(list[tuple[str, SourceLoader]], selected)[0][1])
    loader(fetch_text=lambda _url, _timeout: "", timeout_s=5, retries=0, backoff_s=0.0)
    assert seen["board_keys"] == frozenset(
        {"job-boards.greenhouse.io/guerrilla-games", "job-boards.eu.greenhouse.io/kambi"}
    )


def test_board_selection_for_an_unsupported_adapter_fails_loudly() -> None:
    loaders = [("lever_sources", cast(SourceLoader, lambda **_: []))]

    with pytest.raises(OnlySourcesSelectionError, match="does not support board selection"):
        _only_sources_selection(_args(comma="lever:api.lever.co/acme"), loaders)


def test_board_selection_without_a_matching_family_loader_fails_loudly() -> None:
    with pytest.raises(
        OnlySourcesSelectionError, match="No requested --only-sources entries matched"
    ):
        _only_sources_selection(
            _args(comma="greenhouse:job-boards.greenhouse.io/guerrilla-games"), _loaders()
        )
