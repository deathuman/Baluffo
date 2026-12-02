#!/usr/bin/env python3
"""Validate the source-sync checkpoint tags and record their moves.

`last-known-good` and `rollback-YYYY-MM-DD` are movable checkpoint tags published
by `.github/workflows/source-sync-checkpoints.yml` after a successful
`validate-source-sync` run on `main`. They are not release tags.

The default check fetches `origin`'s tags and main, compares the local tags with
the remote ones, and fails when a checkpoint tag is missing, has drifted, is not
an ancestor of `origin/main`, or when the newest rollback tag does not name the
same commit as `last-known-good`. It reports a stale move log as a warning;
`--require-log` turns that warning into a failure. `--record` appends the current
pair to `docs/checkpoint-tag-moves.json`.

`--local` validates the local refs only, for offline inspection and tests.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

LAST_KNOWN_GOOD = "last-known-good"
ROLLBACK_PREFIX = "rollback-"
DEFAULT_LOG = Path("docs/checkpoint-tag-moves.json")
DEFAULT_MAIN_BRANCH = "main"
_LOG_SCHEMA_VERSION = 1
_ROLLBACK_RE = re.compile(r"\Arollback-(\d{4}-\d{2}-\d{2})\Z")


@dataclass(frozen=True)
class Checkpoint:
    """The two tags that are published together for one validated main commit."""

    last_known_good: str
    rollback_tag: str
    commit: str

    @property
    def tags(self) -> dict[str, str]:
        return {LAST_KNOWN_GOOD: self.commit, self.rollback_tag: self.commit}


def _is_checkpoint_tag(name: str) -> bool:
    return name == LAST_KNOWN_GOOD or name.startswith(ROLLBACK_PREFIX)


def rollback_tag_date(name: str) -> str | None:
    """Return the ISO date part of a well-formed `rollback-YYYY-MM-DD` tag."""
    match = _ROLLBACK_RE.fullmatch(name)
    if match is None:
        return None
    try:
        date.fromisoformat(match.group(1))
    except ValueError:
        return None
    return match.group(1)


def newest_rollback_tag(tags: Mapping[str, str]) -> str | None:
    """Return the newest date-stamped rollback tag, if any."""
    names = [name for name in tags if rollback_tag_date(name)]
    if not names:
        return None
    return max(names, key=lambda name: rollback_tag_date(name) or "")


def validate_checkpoint_tags(
    tags: Mapping[str, str],
    main_commit: str,
    is_ancestor: Callable[[str], bool],
) -> tuple[list[str], Checkpoint | None]:
    """Validate the checkpoint pair against the main commit.

    Every checkpoint tag must resolve to a commit reachable from main, and the
    newest rollback tag must name the same commit as `last-known-good`.
    """
    errors: list[str] = []
    last_known_good = tags.get(LAST_KNOWN_GOOD)
    if not last_known_good:
        errors.append(f"{LAST_KNOWN_GOOD} tag is missing")

    malformed = sorted(
        name
        for name in tags
        if name.startswith(ROLLBACK_PREFIX) and rollback_tag_date(name) is None
    )
    errors.extend(f"{name} does not use the rollback-YYYY-MM-DD form" for name in malformed)

    rollback_tags = sorted(name for name in tags if rollback_tag_date(name))
    if not rollback_tags:
        errors.append("no rollback-<date> tag is present")

    checked = ([LAST_KNOWN_GOOD] if last_known_good else []) + rollback_tags
    for name in checked:
        commit = tags[name]
        if not is_ancestor(commit):
            errors.append(f"{name} ({commit[:12]}) is not an ancestor of main ({main_commit[:12]})")

    latest = newest_rollback_tag(tags)
    if last_known_good and latest and tags[latest] != last_known_good:
        errors.append(
            f"{latest} ({tags[latest][:12]}) does not match "
            f"{LAST_KNOWN_GOOD} ({last_known_good[:12]})"
        )

    if errors or last_known_good is None or latest is None:
        return errors, None
    return [], Checkpoint(last_known_good, latest, last_known_good)


def tag_drift_errors(
    local: Mapping[str, str],
    remote: Mapping[str, str],
) -> list[str]:
    """Report checkpoint tags whose local and remote targets differ."""
    errors = []
    for name in sorted(set(local) | set(remote)):
        if local.get(name) != remote.get(name):
            local_sha = local.get(name, "missing")[:12]
            remote_sha = remote.get(name, "missing")[:12]
            errors.append(f"{name}: local {local_sha} != remote {remote_sha}")
    return errors


def parse_remote_tags(output: str) -> dict[str, str]:
    """Parse `git ls-remote --tags` output, peeling annotated tags."""
    direct: dict[str, str] = {}
    peeled: dict[str, str] = {}
    for line in output.splitlines():
        sha, separator, ref = line.partition("\t")
        if not separator or not ref.startswith("refs/tags/"):
            continue
        name = ref.removeprefix("refs/tags/")
        if name.endswith("^{}"):
            peeled[name[:-3]] = sha
        else:
            direct[name] = sha
    direct.update(peeled)
    return direct


def load_move_log(path: Path) -> dict[str, Any]:
    """Load the tracked move log, or an empty mapping when it does not exist."""
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schemaVersion") != _LOG_SCHEMA_VERSION:
        raise ValueError(f"unsupported move-log schema in {path}")
    return data


def _logged_checkpoints(data: Mapping[str, Any]) -> dict[str, str]:
    raw = data.get("checkpoints")
    if not isinstance(raw, dict):
        return {}
    return {str(tag): str(commit) for tag, commit in raw.items()}


def build_move_entry(
    previous: Mapping[str, str],
    current: Mapping[str, str],
    *,
    recorded_at: str,
    reason: str,
) -> dict[str, Any] | None:
    """Build one move entry, or None when the checkpoint pair is unchanged."""
    # Only the current pair can move. An older rollback tag drops out of the
    # tracked pair but still exists, so recording it as deleted would be false.
    changes = [
        {
            "tag": tag,
            "from": previous.get(tag),
            "to": current[tag],
        }
        for tag in sorted(current)
        if previous.get(tag) != current[tag]
    ]
    if not changes:
        return None
    return {"recordedAt": recorded_at, "reason": reason, "changes": changes}


def record_checkpoint(
    path: Path,
    checkpoint: Checkpoint,
    main_commit: str,
    *,
    recorded_at: str,
    reason: str,
) -> bool:
    """Append a checkpoint move to the log. Return whether anything changed."""
    data = (
        load_move_log(path)
        if path.exists()
        else {
            "schemaVersion": _LOG_SCHEMA_VERSION,
            "moves": [],
        }
    )
    current = checkpoint.tags
    entry = build_move_entry(
        _logged_checkpoints(data),
        current,
        recorded_at=recorded_at,
        reason=reason,
    )
    if entry is None:
        return False

    moves = data.get("moves")
    history = list(moves) if isinstance(moves, list) else []
    data.update(
        {
            "schemaVersion": _LOG_SCHEMA_VERSION,
            "recordedAt": recorded_at,
            "main": main_commit,
            "checkpoints": current,
            "moves": [*history, entry],
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    # Always write LF: the worktree eol gate compares this file's bytes with
    # `.gitattributes`, and `write_text` would translate to CRLF on Windows.
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8", newline="\n")
    return True


def log_is_current(data: Mapping[str, Any], checkpoint: Checkpoint) -> bool:
    return _logged_checkpoints(data) == checkpoint.tags


def _run_git(
    repo: Path,
    *args: str,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=repo,
        text=True,
        capture_output=True,
        check=check,
    )


def _git_output(repo: Path, *args: str) -> str:
    return _run_git(repo, *args).stdout.strip()


def read_local_checkpoint_tags(repo: Path) -> dict[str, str]:
    """Read checkpoint tags from one for-each-ref snapshot, peeling annotations."""
    output = _git_output(
        repo,
        "for-each-ref",
        "--format=%(refname:short)\t%(objectname)\t%(*objectname)",
        "refs/tags",
    )
    tags: dict[str, str] = {}
    for line in output.splitlines():
        name, _, rest = line.partition("\t")
        direct, _, peeled = rest.partition("\t")
        if _is_checkpoint_tag(name):
            tags[name] = peeled or direct
    return tags


def read_remote_checkpoint_tags(repo: Path, remote: str) -> dict[str, str]:
    """Read origin's checkpoint tags without trusting the local refs."""
    output = _git_output(repo, "ls-remote", "--tags", remote)
    return {
        name: sha for name, sha in parse_remote_tags(output).items() if _is_checkpoint_tag(name)
    }


def fetch_checkpoint_refs(repo: Path, remote: str) -> None:
    """Force-update checkpoint tags and the remote-tracking main branch."""
    _run_git(
        repo,
        "fetch",
        "--tags",
        "--force",
        remote,
        f"+refs/heads/{DEFAULT_MAIN_BRANCH}:refs/remotes/{remote}/{DEFAULT_MAIN_BRANCH}",
    )


def resolve_main(repo: Path, ref: str) -> tuple[str, str]:
    """Resolve the configured ref, falling back to local `main` for the default."""
    candidates = [ref]
    if ref == "origin/main":
        candidates.append("main")
    for candidate in candidates:
        result = _run_git(
            repo,
            "rev-parse",
            "--verify",
            f"{candidate}^{{commit}}",
            check=False,
        )
        if result.returncode == 0:
            return candidate, result.stdout.strip()
    raise RuntimeError(f"cannot resolve {ref!r} or 'main' to a commit")


def _is_ancestor(repo: Path, commit: str, main_commit: str) -> bool:
    result = _run_git(
        repo,
        "merge-base",
        "--is-ancestor",
        commit,
        main_commit,
        check=False,
    )
    if result.returncode not in (0, 1):
        detail = result.stderr.strip() or f"git merge-base exited {result.returncode}"
        raise RuntimeError(detail)
    return result.returncode == 0


def _ancestry_check(repo: Path, main_commit: str) -> Callable[[str], bool]:
    """Use one graph read when possible; per-tag merge-base in a shallow clone."""
    shallow = _git_output(repo, "rev-parse", "--is-shallow-repository") == "true"
    if shallow:
        return lambda commit: _is_ancestor(repo, commit, main_commit)
    ancestors = set(_git_output(repo, "rev-list", main_commit).splitlines())
    return lambda commit: commit in ancestors


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--main-ref", default="origin/main")
    parser.add_argument("--remote", default="origin")
    parser.add_argument("--log", type=Path, default=DEFAULT_LOG)
    parser.add_argument(
        "--fetch",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fetch tags and main from the remote before checking (default: on).",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Validate local refs only; skip fetch and remote comparison.",
    )
    parser.add_argument(
        "--record",
        action="store_true",
        help="Append any checkpoint move to the move log.",
    )
    parser.add_argument(
        "--require-log",
        action="store_true",
        help="Fail when the move log is missing or stale instead of warning.",
    )
    parser.add_argument(
        "--reason",
        default="checkpoint recorded manually",
        help="Reason stored on a recorded move.",
    )
    args = parser.parse_args(argv)

    repo = args.repo.resolve()
    log_path = args.log if args.log.is_absolute() else repo / args.log
    try:
        if args.local:
            main_ref, main_commit = resolve_main(
                repo,
                "main" if args.main_ref == "origin/main" else args.main_ref,
            )
            tags = read_local_checkpoint_tags(repo)
        else:
            if args.fetch:
                fetch_checkpoint_refs(repo, args.remote)
            tags = read_local_checkpoint_tags(repo)
            remote_tags = read_remote_checkpoint_tags(repo, args.remote)
            drift = tag_drift_errors(tags, remote_tags)
            if drift:
                print(
                    f"FAIL local and {args.remote} checkpoint tags differ "
                    f"(run git fetch --tags --force {args.remote}):",
                    file=sys.stderr,
                )
                for error in drift:
                    print(f"  - {error}", file=sys.stderr)
                return 1
            main_ref, main_commit = resolve_main(repo, args.main_ref)
        errors, checkpoint = validate_checkpoint_tags(
            tags,
            main_commit,
            _ancestry_check(repo, main_commit),
        )
    except (OSError, RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"FAIL {exc}", file=sys.stderr)
        return 1

    if errors or checkpoint is None:
        print("FAIL checkpoint tags are not valid main checkpoints:", file=sys.stderr)
        for error in errors:
            print(f"  - {error}", file=sys.stderr)
        return 1

    rollback_count = sum(1 for name in tags if rollback_tag_date(name))
    source = "local refs" if args.local else args.remote
    print(
        f"PASS {checkpoint.rollback_tag}={checkpoint.commit[:12]} and "
        f"{LAST_KNOWN_GOOD}={checkpoint.commit[:12]} are on {main_ref} "
        f"({main_commit[:12]}) via {source}; {rollback_count} rollback tags checked",
        flush=True,
    )

    if args.record:
        recorded = record_checkpoint(
            log_path,
            checkpoint,
            main_commit,
            recorded_at=_now(),
            reason=args.reason,
        )
        verb = "RECORDED" if recorded else "UNCHANGED"
        print(f"{verb} {log_path}", flush=True)
        return 0

    try:
        data = load_move_log(log_path)
    except (OSError, ValueError) as exc:
        print(f"FAIL move log {log_path}: {exc}", file=sys.stderr)
        return 1
    if not data:
        message = f"no checkpoint move log at {log_path}; run --record"
        print(f"WARN {message}", file=sys.stderr)
        return 1 if args.require_log else 0
    if not log_is_current(data, checkpoint):
        message = (
            f"checkpoint moved since {log_path} was recorded; run --record "
            "and commit the updated log"
        )
        print(f"WARN {message}", file=sys.stderr)
        return 1 if args.require_log else 0
    print(f"PASS checkpoint move log is current ({log_path})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
