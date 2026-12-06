"""Bump-helper behaviour: the core release artifacts, plus drift detection.

The small fixture omits optional Umbrel app-store artifacts; when present, the
bump synchronizes them with `src/app_version.py`, including the private app
store's `releaseNotes`. A half-applied bump must still be reported instead of
carried forward.
"""

import sys
from pathlib import Path

import pytest
import yaml

# --- Release artifacts ----------------------------------------------------


def _load_bump_version(repo_root: Path):
    import importlib

    sys.path.insert(0, str(repo_root / "scripts"))
    try:
        return importlib.import_module("bump_version")
    finally:
        sys.path.pop(0)


def _write_bump_fixture(
    root: Path,
    *,
    app_version: str = "0.3.019",
    changelog_version: str = "0.3.019",
    current_version: str = "0.3.019",
) -> None:
    """A minimal release tree carrying the three version-bearing artifacts."""
    (root / "src").mkdir(parents=True)
    (root / "src" / "app_version.py").write_text(
        f'APP_VERSION = "{app_version}"\n', encoding="utf-8"
    )
    (root / "docs").mkdir()
    (root / "docs" / "CHANGELOG.md").write_text(
        "# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- pending work\n\n"
        f"## [{changelog_version}] - 2026-10-14\n\n### Fixed\n\n- shipped work\n",
        encoding="utf-8",
    )
    (root / "dist" / "baluffo-ship" / "app").mkdir(parents=True)
    (root / "dist" / "baluffo-ship" / "app" / "current.txt").write_text(
        f"{current_version}\n", encoding="utf-8"
    )


def test_bump_version_moves_every_artifact(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The happy path, and no drift on a consistent tree."""
    bump_version = _load_bump_version(repo_root)
    _write_bump_fixture(tmp_path)
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.9.900", "--date", "2026-01-02"])
    output = capsys.readouterr().out

    assert exit_code == 0
    assert "drift" not in output
    assert "skipping" not in output
    assert 'APP_VERSION = "0.9.900"' in (tmp_path / "src" / "app_version.py").read_text(
        encoding="utf-8"
    )
    changelog = (tmp_path / "docs" / "CHANGELOG.md").read_text(encoding="utf-8")
    # A version heading is followed by a blank line, like every hand-written
    # section; the next release's notes are generated from this text.
    assert "## [0.9.900] - 2026-01-02\n\n### Fixed" in changelog
    assert (tmp_path / "dist" / "baluffo-ship" / "app" / "current.txt").read_text(
        encoding="utf-8"
    ) == "0.9.900\n"


def test_bump_version_archives_the_evicted_oldest_section(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sixth released section moves to the archive instead of being deleted."""
    bump_version = _load_bump_version(repo_root)
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "app_version.py").write_text('APP_VERSION = "0.3.005"\n', encoding="utf-8")
    (tmp_path / "docs").mkdir()
    sections = "\n".join(
        f"## [0.3.00{index}] - 2026-01-0{index}\n\n### Fixed\n\n- fix {index}\n"
        for index in range(5, 0, -1)
    )
    (tmp_path / "docs" / "CHANGELOG.md").write_text(
        f"# Changelog\n\n## [Unreleased]\n\n### Fixed\n\n- pending\n\n{sections}",
        encoding="utf-8",
    )
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.3.006", "--date", "2026-02-01"])

    assert exit_code == 0
    changelog = (tmp_path / "docs" / "CHANGELOG.md").read_text(encoding="utf-8")
    archive = (tmp_path / "docs" / "CHANGELOG-ARCHIVE.md").read_text(encoding="utf-8")
    assert changelog.count("## [0.3.00") == 5
    assert "## [0.3.001]" not in changelog
    assert "## [0.3.001]" in archive
    assert "## [0.3.006]" in changelog


def test_bump_version_works_on_a_checkout_that_was_never_packaged(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No `dist/` artifact yet: move the two files that exist, invent nothing."""
    bump_version = _load_bump_version(repo_root)
    _write_bump_fixture(tmp_path)
    current_txt = tmp_path / "dist" / "baluffo-ship" / "app" / "current.txt"
    current_txt.unlink()
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.9.900", "--date", "2026-01-02"])

    assert exit_code == 0
    assert 'APP_VERSION = "0.9.900"' in (tmp_path / "src" / "app_version.py").read_text(
        encoding="utf-8"
    )
    assert "## [0.9.900] - 2026-01-02" in (tmp_path / "docs" / "CHANGELOG.md").read_text(
        encoding="utf-8"
    )
    assert not current_txt.exists()


def test_bump_version_stops_on_half_applied_previous_bump(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A version that reached only some artifacts is reported, not carried forward."""
    bump_version = _load_bump_version(repo_root)
    _write_bump_fixture(tmp_path, changelog_version="0.3.018", current_version="0.3.018")
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.9.900", "--date", "2026-01-02"])
    captured = capsys.readouterr()

    assert exit_code == 2
    assert "version drift detected" in captured.err
    assert "src/app_version.py declares 0.3.019" in captured.err
    assert "docs/CHANGELOG.md: 0.3.018" in captured.err
    assert "dist/baluffo-ship/app/current.txt: 0.3.018" in captured.err
    # Nothing was written: the point is to stop, not to paper over the gap.
    assert 'APP_VERSION = "0.3.019"' in (tmp_path / "src" / "app_version.py").read_text(
        encoding="utf-8"
    )


def test_bump_version_allow_drift_rewrites_every_present_artifact(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """`--allow-drift` is the deliberate escape hatch, and it resolves the drift."""
    bump_version = _load_bump_version(repo_root)
    _write_bump_fixture(tmp_path, changelog_version="0.3.018")
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.9.900", "--date", "2026-01-02", "--allow-drift"])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "version drift detected" in captured.err
    assert 'APP_VERSION = "0.9.900"' in (tmp_path / "src" / "app_version.py").read_text(
        encoding="utf-8"
    )
    assert "## [0.9.900] - 2026-01-02" in (tmp_path / "docs" / "CHANGELOG.md").read_text(
        encoding="utf-8"
    )
    assert (tmp_path / "dist" / "baluffo-ship" / "app" / "current.txt").read_text(
        encoding="utf-8"
    ) == "0.9.900\n"


def _write_umbrel_listing(root: Path) -> None:
    """An Umbrel manifest still carrying the previous release's folded notes."""
    (root / "deathuman-baluffo").mkdir()
    (root / "deathuman-baluffo" / "umbrel-app.yml").write_text(
        "manifestVersion: 1.1\n"
        'version: "0.3.019"\n'
        "releaseNotes: >-\n"
        "  Release 0.3.019 has nothing new for the container.\n"
        "storage:\n"
        "  dataRoot: data\n",
        encoding="utf-8",
    )


def test_bump_version_rewrites_the_umbrel_listing_notes(
    repo_root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Umbrel listing describes the release being cut, not the previous one."""
    bump_version = _load_bump_version(repo_root)
    _write_bump_fixture(tmp_path)
    _write_umbrel_listing(tmp_path)
    monkeypatch.setattr(bump_version, "ROOT", tmp_path)

    exit_code = bump_version.main(["0.9.900", "--date", "2026-01-02"])

    assert exit_code == 0
    manifest_text = (tmp_path / "deathuman-baluffo" / "umbrel-app.yml").read_text(encoding="utf-8")
    manifest = yaml.safe_load(manifest_text)
    notes = manifest["releaseNotes"]
    # The store's packaging guidance asks for a folded scalar; this pins the
    # emission style, which the parsed value alone cannot.
    assert manifest["version"] == "0.9.900"
    # Exact value: the folded source has to parse back to these line breaks.
    assert notes == "Release 0.9.900\n\n**Fixed**\n- pending work"
    assert "shipped work" not in notes
    assert "Release 0.3.019" not in notes
    assert "## [" not in notes
    assert "releaseNotes: >-" in manifest_text
    assert manifest["storage"] == {"dataRoot": "data"}


def test_bump_umbrel_release_notes_refuses_an_inline_field(repo_root: Path) -> None:
    """An inline field is refused, never half-rewritten beside its old body."""
    bump_version = _load_bump_version(repo_root)

    with pytest.raises(ValueError, match="no releaseNotes block"):
        bump_version.bump_umbrel_release_notes(
            'version: "0.3.019"\nreleaseNotes: old\n', "Release 0.9.900"
        )


def test_render_umbrel_release_notes_joins_a_wrapped_bullet(repo_root: Path) -> None:
    """A bullet the changelog wraps stays one sentence in the store copy."""
    bump_version = _load_bump_version(repo_root)
    changelog = (
        "# Changelog\n\n## [0.9.900] - 2026-01-02\n\n### Fixed\n\n"
        "- A bullet that wraps\n  onto the next line.\n"
    )

    assert bump_version.render_umbrel_release_notes(changelog, "0.9.900") == (
        "Release 0.9.900\n\n**Fixed**\n- A bullet that wraps onto the next line."
    )


def test_bump_umbrel_release_notes_refuses_a_manifest_without_the_field(
    repo_root: Path,
) -> None:
    """A manifest with no `releaseNotes` fails instead of shipping stale prose."""
    bump_version = _load_bump_version(repo_root)

    with pytest.raises(ValueError, match="no releaseNotes"):
        bump_version.bump_umbrel_release_notes('version: "0.3.019"\n', "Release 0.9.900")


def test_bump_umbrel_release_notes_refuses_an_unterminated_block(repo_root: Path) -> None:
    """A block whose last line has no newline is replaced, never merged into."""
    bump_version = _load_bump_version(repo_root)

    with pytest.raises(ValueError, match="no releaseNotes"):
        bump_version.bump_umbrel_release_notes(
            'version: "0.3.019"\nreleaseNotes: >-\n  old', "Release 0.9.900"
        )


def test_render_umbrel_release_notes_keeps_every_bullet(repo_root: Path) -> None:
    """A section's bullets each keep their own line in the store copy."""
    bump_version = _load_bump_version(repo_root)
    changelog = (
        "# Changelog\n\n## [Unreleased]\n\n## [0.9.900] - 2026-01-02\n\n"
        "### Changed\n\n- first\n- second\n\n### Notes\n\n- note\n"
    )

    assert bump_version.render_umbrel_release_notes(changelog, "0.9.900") == (
        "Release 0.9.900\n\n**Changed**\n- first\n- second\n\n**Notes**\n- note"
    )
