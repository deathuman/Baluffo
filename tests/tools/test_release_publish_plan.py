from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from tools.release_publish_plan import PublishPlanError, main, plan_publish
from tools.resolve_release_assets import asset_names

TAG = "v9.9.9"
VERSION = "9.9.9"
ASSETS = asset_names(VERSION)


def release(
    *,
    release_id: int = 101,
    draft: bool,
    assets: list[dict[str, Any]] | None = None,
    tag: str = TAG,
) -> dict[str, Any]:
    return {
        "id": release_id,
        "tag_name": tag,
        "draft": draft,
        "assets": (
            assets
            if assets is not None
            else [{"name": name, "state": "uploaded"} for name in ASSETS]
        ),
    }


def complete_assets(state: str = "uploaded") -> list[dict[str, Any]]:
    return [{"name": name, "state": state} for name in ASSETS]


def test_no_release_creates_a_draft() -> None:
    plan = plan_publish([], tag=TAG, expected_assets=ASSETS)

    assert plan.mode == "create"
    assert plan.release_id is None
    assert plan.github_outputs() == ["mode=create", "release_id=", "draft=true"]


def test_one_draft_is_staged() -> None:
    plan = plan_publish([release(draft=True)], tag=TAG, expected_assets=ASSETS)

    assert plan.mode == "stage"
    assert plan.release_id == 101
    assert plan.github_outputs() == ["mode=stage", "release_id=101", "draft=true"]


def test_a_published_complete_release_is_skipped() -> None:
    plan = plan_publish([release(draft=False)], tag=TAG, expected_assets=ASSETS)

    assert plan.mode == "skip"
    assert plan.release_id == 101
    assert plan.assets == tuple(ASSETS)
    assert plan.github_outputs() == ["mode=skip", "release_id=101", "draft=false"]


def test_a_published_release_with_a_missing_asset_fails() -> None:
    partial = complete_assets()[:-1]

    with pytest.raises(PublishPlanError, match="never repaired silently") as caught:
        plan_publish([release(draft=False, assets=partial)], tag=TAG, expected_assets=ASSETS)

    assert "not attached" in str(caught.value)
    assert ASSETS[-1] in str(caught.value)


def test_a_published_release_with_a_starter_asset_fails() -> None:
    assets = complete_assets()
    assets[0]["state"] = "starter"

    with pytest.raises(PublishPlanError, match="state='starter'"):
        plan_publish([release(draft=False, assets=assets)], tag=TAG, expected_assets=ASSETS)


def test_two_releases_at_one_tag_fail() -> None:
    with pytest.raises(PublishPlanError, match="more than one release object"):
        plan_publish(
            [release(draft=True), release(release_id=102, draft=False)],
            tag=TAG,
            expected_assets=ASSETS,
        )


def test_slurped_pages_and_other_tags_are_flattened() -> None:
    payload = [
        [release(tag="v9.9.8", release_id=99, draft=False)],
        [release(draft=False)],
    ]

    plan = plan_publish(payload, tag=TAG, expected_assets=ASSETS)

    assert plan.mode == "skip"
    assert plan.release_id == 101


def test_a_malformed_listing_fails() -> None:
    with pytest.raises(PublishPlanError, match="JSON array"):
        plan_publish({"unexpected": True}, tag=TAG, expected_assets=ASSETS)


def test_cli_prints_github_outputs_and_evidence(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    listing = tmp_path / "releases.json"
    listing.write_text(json.dumps([[release(draft=False)]]), encoding="utf-8")

    exit_code = main(["--tag", TAG, "--version", VERSION, "--releases", str(listing)])
    captured = capsys.readouterr()

    assert exit_code == 0
    assert captured.out.splitlines() == ["mode=skip", "release_id=101", "draft=false"]
    assert "will not write to it" in captured.err
    assert f"all {len(ASSETS)} contract assets" in captured.err


def test_cli_fails_on_an_incomplete_public_release(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    listing = tmp_path / "releases.json"
    listing.write_text(
        json.dumps([release(draft=False, assets=complete_assets()[:-1])]),
        encoding="utf-8",
    )

    exit_code = main(["--tag", TAG, "--version", VERSION, "--releases", str(listing)])
    captured = capsys.readouterr()

    assert exit_code == 1
    assert captured.out == ""
    assert "never repaired silently" in captured.err
