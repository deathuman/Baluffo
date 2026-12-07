"""Guardrail tests for the docs/INDEX.md header-marker check in ``release_docs_policy``.

The check exists because the marker reached 40,894 characters: a summary per docs edit,
then each earlier summary nested under ``earlier, ...``. Both directions are pinned on
throwaway trees, so a rejection cannot touch the tracked index.
"""

from pathlib import Path

import pytest

from tools.repo_health import release_docs_policy as policy

_HEADER = "# Documentation Index\n\n> - **Status:** Active\n> - **Use this when:** finding a doc\n"


def _repo_with_marker(tmp_path: Path, marker: str | None) -> Path:
    """A throwaway repo whose only content is docs/INDEX.md with (or without) a marker."""
    repo = tmp_path / "repo"
    docs = repo / "docs"
    docs.mkdir(parents=True)
    body = _HEADER + (f"{marker}\n" if marker is not None else "")
    (docs / "INDEX.md").write_text(body + "\nUse this page as the wiki home.\n", encoding="utf-8")
    return repo


def _check(repo: Path) -> None:
    policy.test_index_last_updated_marker_stays_a_marker(repo)


def test_marker_check_accepts_the_current_tree(repo_root: Path) -> None:
    _check(repo_root)


def test_marker_check_accepts_a_dated_one_liner(tmp_path: Path) -> None:
    _check(
        _repo_with_marker(
            tmp_path,
            "> - **Last updated:** 2026-12-07 (added `plans/example-plan.md` to the plan table)",
        )
    )


def test_marker_check_rejects_the_accumulated_chain(tmp_path: Path) -> None:
    """The shape that shipped: a new summary plus every earlier one, nested."""
    entries = [
        "> - **Last updated:** 2026-12-04 (deleted a finished plan",
        *(f"earlier, 2026-11-{day:02d} (indexed a snapshot" for day in range(1, 25)),
    ]
    marker = "; ".join(entries) + ")" * len(entries)
    assert len(marker) > policy.INDEX_MARKER_MAX_CHARS

    with pytest.raises(AssertionError, match=f"the cap is {policy.INDEX_MARKER_MAX_CHARS}"):
        _check(_repo_with_marker(tmp_path, marker))


@pytest.mark.parametrize(
    "chain",
    ["earlier, 2026-12-01 (added a plan)", "earlier 2026-12-01: added a plan"],
)
def test_marker_check_rejects_an_earlier_entry_under_the_cap(tmp_path: Path, chain: str) -> None:
    """Under the cap is not enough: carrying an earlier entry is the pattern itself.

    The parameter is the older `; earlier` form too, so changing the punctuation does not
    get past the check.
    """
    marker = f"> - **Last updated:** 2026-12-04 (indexed a snapshot; {chain})"

    with pytest.raises(AssertionError, match="carries an earlier entry"):
        _check(_repo_with_marker(tmp_path, marker))


def test_marker_check_rejects_a_marker_without_a_date(tmp_path: Path) -> None:
    with pytest.raises(AssertionError, match="YYYY-MM-DD"):
        _check(_repo_with_marker(tmp_path, "> - **Last updated:** sometime last week"))


def test_marker_check_rejects_a_missing_marker(tmp_path: Path) -> None:
    with pytest.raises(AssertionError, match="no `Last updated` marker"):
        _check(_repo_with_marker(tmp_path, None))


def test_marker_check_rejects_a_second_marker_in_the_body(tmp_path: Path) -> None:
    """A second marker is the same log one line lower, so it is not a way around the cap."""
    repo = _repo_with_marker(tmp_path, "> - **Last updated:** 2026-12-07 (added a plan)")
    index = repo / "docs" / "INDEX.md"
    index.write_text(
        index.read_text(encoding="utf-8") + "\n> - **Last updated:** 2026-12-01 (previous entry)\n",
        encoding="utf-8",
    )

    with pytest.raises(AssertionError, match="carries 2 `Last updated` markers"):
        _check(repo)
