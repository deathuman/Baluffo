from __future__ import annotations

import json
import subprocess
from pathlib import Path

from tools.check_checkpoint_tags import (
    Checkpoint,
    build_move_entry,
    log_is_current,
    main,
    newest_rollback_tag,
    parse_remote_tags,
    record_checkpoint,
    rollback_tag_date,
    validate_checkpoint_tags,
)

ROOT = Path(__file__).resolve().parents[1]
RELEASE_PATH = ROOT / "docs" / "RELEASE.md"
OLD = "a" * 40
NEW = "b" * 40
MAIN = "c" * 40


def _all_on_main(_commit: str) -> bool:
    return True


def test_rollback_tag_date_requires_the_date_form() -> None:
    assert rollback_tag_date("rollback-2026-11-30") == "2026-11-30"
    assert rollback_tag_date("rollback-2026-02-30") is None
    assert rollback_tag_date("rollback-latest") is None
    assert rollback_tag_date("last-known-good") is None


def test_parse_remote_tags_prefers_the_peeled_commit_for_annotated_tags() -> None:
    output = (
        "tag-object\trefs/tags/last-known-good\n"
        "commit-object\trefs/tags/last-known-good^{}\n"
        "lightweight-commit\trefs/tags/rollback-2026-11-30\n"
    )

    assert parse_remote_tags(output) == {
        "last-known-good": "commit-object",
        "rollback-2026-11-30": "lightweight-commit",
    }


def test_newest_rollback_tag_uses_the_date_not_the_tag_order() -> None:
    tags = {
        "last-known-good": NEW,
        "rollback-2026-11-25": OLD,
        "rollback-2026-11-30": NEW,
        "rollback-2026-10-09": OLD,
    }

    assert newest_rollback_tag(tags) == "rollback-2026-11-30"
    assert newest_rollback_tag({"last-known-good": NEW}) is None


def test_valid_checkpoint_pair_names_one_main_commit() -> None:
    tags = {
        "last-known-good": NEW,
        "rollback-2026-11-25": OLD,
        "rollback-2026-11-30": NEW,
    }

    errors, checkpoint = validate_checkpoint_tags(tags, MAIN, _all_on_main)

    assert errors == []
    assert checkpoint is not None
    assert checkpoint.last_known_good == NEW
    assert checkpoint.rollback_tag == "rollback-2026-11-30"
    assert checkpoint.commit == NEW
    assert checkpoint.tags == {
        "last-known-good": NEW,
        "rollback-2026-11-30": NEW,
    }


def test_off_main_rollback_tag_is_rejected() -> None:
    tags = {
        "last-known-good": NEW,
        "rollback-2026-11-25": OLD,
        "rollback-2026-11-30": NEW,
    }

    errors, checkpoint = validate_checkpoint_tags(
        tags,
        MAIN,
        lambda commit: commit != OLD,
    )

    assert checkpoint is None
    assert any("rollback-2026-11-25" in error for error in errors)
    assert any("not an ancestor" in error for error in errors)


def test_newest_rollback_tag_must_match_last_known_good() -> None:
    tags = {
        "last-known-good": OLD,
        "rollback-2026-11-25": OLD,
        "rollback-2026-11-30": NEW,
    }

    errors, checkpoint = validate_checkpoint_tags(tags, MAIN, _all_on_main)

    assert checkpoint is None
    assert any("does not match last-known-good" in error for error in errors)


def test_missing_checkpoint_tags_are_reported() -> None:
    errors, checkpoint = validate_checkpoint_tags({}, MAIN, _all_on_main)

    assert checkpoint is None
    assert "last-known-good tag is missing" in errors
    assert "no rollback-<date> tag is present" in errors


def test_move_entry_records_both_a_move_and_a_new_rollback_tag() -> None:
    previous = {
        "last-known-good": OLD,
        "rollback-2026-11-25": OLD,
    }
    current = {
        "last-known-good": NEW,
        "rollback-2026-11-30": NEW,
    }

    entry = build_move_entry(
        previous,
        current,
        recorded_at="2026-11-30T20:00:00Z",
        reason="test move",
    )

    assert entry is not None
    assert entry["recordedAt"] == "2026-11-30T20:00:00Z"
    assert entry["reason"] == "test move"
    assert entry["changes"] == [
        {"tag": "last-known-good", "from": OLD, "to": NEW},
        {"tag": "rollback-2026-11-30", "from": None, "to": NEW},
    ]


def test_record_checkpoint_appends_history_and_is_idempotent(tmp_path: Path) -> None:
    log_path = tmp_path / "checkpoint-tag-moves.json"
    checkpoint = Checkpoint(NEW, "rollback-2026-11-30", NEW)

    assert record_checkpoint(
        log_path,
        checkpoint,
        MAIN,
        recorded_at="2026-11-30T20:00:00Z",
        reason="first record",
    )
    # The worktree eol gate compares the file's bytes with `.gitattributes`, so
    # the recorder must not let the platform translate `\n` into CRLF.
    assert b"\r" not in log_path.read_bytes()
    data = json.loads(log_path.read_text(encoding="utf-8"))
    assert data["checkpoints"] == checkpoint.tags
    assert len(data["moves"]) == 1
    assert log_is_current(data, checkpoint)

    assert not record_checkpoint(
        log_path,
        checkpoint,
        MAIN,
        recorded_at="2026-11-30T21:00:00Z",
        reason="no move",
    )
    assert len(json.loads(log_path.read_text(encoding="utf-8"))["moves"]) == 1


def test_cli_records_a_move_and_fails_until_the_log_is_current(
    tmp_path: Path,
    capsys,
) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args],
            cwd=repo,
            check=True,
            text=True,
            capture_output=True,
        ).stdout.strip()

    git("init", "-b", "main")
    git("config", "user.email", "checkpoint-test@example.invalid")
    git("config", "user.name", "Checkpoint Test")
    git("commit", "--allow-empty", "-m", "first")
    first = git("rev-parse", "HEAD")
    git("tag", "last-known-good", first)
    git("tag", "rollback-2026-11-30", first)

    assert main(["--repo", str(repo), "--local", "--record"]) == 0
    assert main(["--repo", str(repo), "--local"]) == 0
    capsys.readouterr()

    git("commit", "--allow-empty", "-m", "second")
    second = git("rev-parse", "HEAD")
    git("tag", "-f", "last-known-good", second)
    git("tag", "rollback-2026-12-01", second)

    assert main(["--repo", str(repo), "--local"]) == 0
    assert "WARN checkpoint moved" in capsys.readouterr().err

    assert main(["--repo", str(repo), "--local", "--require-log"]) == 1
    assert "checkpoint moved" in capsys.readouterr().err

    assert main(["--repo", str(repo), "--local", "--record"]) == 0
    data = json.loads((repo / "docs" / "checkpoint-tag-moves.json").read_text(encoding="utf-8"))
    assert len(data["moves"]) == 2
    assert data["checkpoints"]["last-known-good"] == second


def test_cli_is_remote_authoritative_and_records_the_remote_move(
    tmp_path: Path,
    capsys,
) -> None:
    remote = tmp_path / "remote.git"
    repo = tmp_path / "repo"
    subprocess.run(
        ["git", "init", "--bare", str(remote)],
        check=True,
        text=True,
        capture_output=True,
    )
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args],
            cwd=repo,
            check=True,
            text=True,
            capture_output=True,
        ).stdout.strip()

    git("init", "-b", "main")
    git("config", "user.email", "checkpoint-test@example.invalid")
    git("config", "user.name", "Checkpoint Test")
    git("remote", "add", "origin", str(remote))
    git("commit", "--allow-empty", "-m", "first")
    first = git("rev-parse", "HEAD")
    git("tag", "last-known-good", first)
    git("tag", "rollback-2026-11-30", first)
    git("push", "origin", "main", "--tags")

    assert main(["--repo", str(repo), "--record"]) == 0
    assert main(["--repo", str(repo)]) == 0
    capsys.readouterr()

    git("commit", "--allow-empty", "-m", "second")
    second = git("rev-parse", "HEAD")
    git("push", "origin", "main")
    # Move the remote tags only. Local tags stay at the first commit, so the
    # no-fetch run sees genuine local/remote drift rather than just a stale log.
    git("tag", "remote-last", second)
    git("tag", "remote-rollback", second)
    git(
        "push",
        "--force",
        "origin",
        "refs/tags/remote-last:refs/tags/last-known-good",
        "refs/tags/remote-rollback:refs/tags/rollback-2026-11-30",
    )
    git("tag", "-d", "remote-last", "remote-rollback")

    assert main(["--repo", str(repo), "--no-fetch"]) == 1
    assert "local and origin checkpoint tags differ" in capsys.readouterr().err

    assert main(["--repo", str(repo)]) == 0
    assert "WARN checkpoint moved" in capsys.readouterr().err

    assert main(["--repo", str(repo), "--require-log"]) == 1
    assert "checkpoint moved" in capsys.readouterr().err

    assert main(["--repo", str(repo), "--record"]) == 0
    data = json.loads((repo / "docs" / "checkpoint-tag-moves.json").read_text(encoding="utf-8"))
    assert data["checkpoints"]["last-known-good"] == second
    assert data["moves"][-1]["changes"] == [
        {"tag": "last-known-good", "from": first, "to": second},
        {"tag": "rollback-2026-11-30", "from": first, "to": second},
    ]


def test_release_guide_documents_checkpoint_recovery() -> None:
    section = (
        RELEASE_PATH.read_text(encoding="utf-8")
        .split("### Checkpoint Recovery", 1)[1]
        .split("\n### ", 1)[0]
    )

    assert "last-known-good" in section
    assert "rollback-" in section
    assert "tools/check_checkpoint_tags.py" in section
    assert "docs/checkpoint-tag-moves.json" in section
    assert "git diff rollback-2026-11-25..origin/main" in section
    assert "git switch --create recovery/checkpoint-2026-11-25" in section
    assert "git diff origin/main..HEAD" in section
    assert "git diff last-known-good..origin/main" in section
    assert "git switch --create recovery/checkpoint-last-known-good last-known-good" in section
    assert "not a stable last-known-good app release" in section
    assert "deliberate recovery snapshot" in section
    assert "ancestor of `origin/main`" in section
    assert "never move a `v*` release tag" in section
