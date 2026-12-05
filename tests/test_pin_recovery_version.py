"""What a release recovery rewrites, and why both files must agree."""

from __future__ import annotations

from pathlib import Path

from scripts.pin_recovery_version import pin_recovery_version


def test_pin_recovery_version_rewrites_the_version_and_its_notes(tmp_path: Path) -> None:
    """A pinned tree must declare the recovered version in both places.

    The build, its manifest, the packaged smoke and the release-notes guardrail
    all read ``APP_VERSION``, and the guardrail compares the tracked
    ``release-notes.md`` heading to it. Rewriting only the version left the
    guardrail failing on a correct recovery, which is why both are pinned here.
    """
    app_version = tmp_path / "app_version.py"
    app_version.write_text('"""Version."""\n\nAPP_VERSION = "0.3.072"\n', encoding="utf-8")
    changelog = tmp_path / "CHANGELOG.md"
    changelog.write_text(
        "# Changelog\n\n## [Unreleased]\n\n"
        "## [0.3.072] - 2026-12-05\n\n### Fixed\n\n- Newer.\n\n"
        "## [0.3.071] - 2026-12-03\n\n### Fixed\n\n- Recovered.\n",
        encoding="utf-8",
    )
    release_notes = tmp_path / "release-notes.md"

    pin_recovery_version(
        "0.3.071",
        app_version_path=app_version,
        changelog_path=changelog,
        release_notes_path=release_notes,
    )

    assert 'APP_VERSION = "0.3.071"' in app_version.read_text(encoding="utf-8")
    assert release_notes.read_text(encoding="utf-8").startswith("## [0.3.071] - 2026-12-03")
