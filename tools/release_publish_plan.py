#!/usr/bin/env python3
"""Decide whether a release run may write to a GitHub release.

GitHub re-runs the jobs that depend on a re-run job. A re-run of one release
channel therefore re-runs ``publish``, and that job must not rewrite a release
that is already public: it used to upload with ``--clobber``, PATCH the body and
undraft without asking. This tool answers the question from the release objects
alone, before any step writes:

* no release at the tag -> ``create`` a draft
* exactly one draft -> ``stage`` it (upload with ``--clobber``, confirm, undraft)
* exactly one public release holding every contract asset in state ``uploaded``
  -> ``skip``; the run makes no writes and still confirms 5/5
* exactly one public release with a missing or incomplete asset -> fail; a
  public release is never repaired silently
* more than one release at the tag -> fail
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools.resolve_release_assets import asset_names  # noqa: E402


class PublishPlanError(ValueError):
    """A release state this run must not write to."""


@dataclass(frozen=True)
class PublishPlan:
    mode: str
    release_id: int | None
    draft: bool
    assets: tuple[str, ...] = ()

    def github_outputs(self) -> list[str]:
        """The ``key=value`` lines the workflow appends to ``$GITHUB_OUTPUT``."""
        release_id = "" if self.release_id is None else str(self.release_id)
        return [
            f"mode={self.mode}",
            f"release_id={release_id}",
            f"draft={'true' if self.draft else 'false'}",
        ]


def _release_objects(payload: Any) -> list[dict[str, Any]]:
    """Flatten one page, ``--slurp`` pages, or a ``{"releases": [...]}`` object."""
    if isinstance(payload, dict):
        rows: Any = payload.get("releases")
    else:
        rows = payload
    if not isinstance(rows, list):
        raise PublishPlanError("the release listing must be a JSON array")
    releases: list[dict[str, Any]] = []
    for row in rows:
        if isinstance(row, list):
            releases.extend(_release_objects(row))
        elif isinstance(row, dict):
            releases.append(row)
        else:
            raise PublishPlanError("the release listing entries must be JSON objects")
    return releases


def plan_publish(
    releases: Any, *, tag: str, expected_assets: list[str] | tuple[str, ...]
) -> PublishPlan:
    """The only decision the publish job is allowed to make."""
    matching = [release for release in _release_objects(releases) if release.get("tag_name") == tag]
    if len(matching) > 1:
        raise PublishPlanError(
            f"more than one release object exists at {tag}; refusing to pick one"
        )
    if not matching:
        return PublishPlan("create", None, True)

    release = matching[0]
    release_id = release.get("id")
    if not isinstance(release_id, int) or isinstance(release_id, bool):
        raise PublishPlanError(f"the release at {tag} has no numeric id")
    if release.get("draft"):
        return PublishPlan("stage", release_id, True)

    assets = {
        str(asset.get("name")): asset
        for asset in release.get("assets") or []
        if isinstance(asset, dict)
    }
    problems: list[str] = []
    for name in expected_assets:
        asset = assets.get(name)
        if asset is None:
            problems.append(f"{name}: not attached")
        elif asset.get("state") != "uploaded":
            problems.append(f"{name}: state={asset.get('state')!r}")
    if problems:
        raise PublishPlanError(
            f"{tag} is public but its assets are incomplete ({'; '.join(problems)}). "
            "A public release is never repaired silently: make a new patch release, "
            "or restore the assets by hand."
        )
    return PublishPlan("skip", release_id, False, tuple(expected_assets))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--tag", required=True, help="Release tag, for example v0.3.077")
    parser.add_argument("--version", required=True, help="Version without its leading v")
    parser.add_argument(
        "--releases",
        required=True,
        help="JSON file holding `gh api --paginate --slurp .../releases` output",
    )
    args = parser.parse_args(argv)

    try:
        payload = json.loads(Path(args.releases).read_text(encoding="utf-8"))
        plan = plan_publish(payload, tag=args.tag, expected_assets=asset_names(args.version))
    except (OSError, json.JSONDecodeError, PublishPlanError) as exc:
        print(f"publish plan failed: {exc}", file=sys.stderr)
        return 1

    if plan.mode == "skip":
        print(
            f"publish plan: {args.tag} is already public with all "
            f"{len(plan.assets)} contract assets; this run will not write to it",
            file=sys.stderr,
        )
    elif plan.mode == "stage":
        print(
            f"publish plan: {args.tag} is a draft; this run will stage it",
            file=sys.stderr,
        )
    else:
        print(
            f"publish plan: no release at {args.tag}; this run will create a draft",
            file=sys.stderr,
        )

    for line in plan.github_outputs():
        print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
