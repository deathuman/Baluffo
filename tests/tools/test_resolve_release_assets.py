"""What `tools/resolve_release_assets.py` must do for every publish reader.

The resolver is the one validator the stage, both channel publish steps, the
confirmation and `verify_release` read. These tests pin the fail-closed cases:
a complete contract resolves each channel, while a string, duplicate or short
contract stops the release instead of letting fewer than five assets publish.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

_spec = importlib.util.spec_from_file_location(
    "resolve_release_assets", _ROOT / "tools" / "resolve_release_assets.py"
)
assert _spec and _spec.loader
resolve_release_assets = importlib.util.module_from_spec(_spec)
sys.modules["resolve_release_assets"] = resolve_release_assets
_spec.loader.exec_module(resolve_release_assets)


def _use(tmp_path: Path, contract: dict[str, Any]) -> Path:
    path = tmp_path / "release-assets.json"
    path.write_text(json.dumps(contract), encoding="utf-8")
    return path


def test_a_complete_contract_resolves_each_channel(tmp_path: Path) -> None:
    contract = _use(
        tmp_path,
        {
            "windows": ["one-{version}.zip", "two-{version}.zip", "manifest.json"],
            "linux": ["three-{version}.AppImage", "manifest-linux.json"],
        },
    )
    assert resolve_release_assets.channel_assets("windows", "1.2.3", contract) == [
        "one-1.2.3.zip",
        "two-1.2.3.zip",
        "manifest.json",
    ]
    assert resolve_release_assets.channel_assets("linux", "1.2.3", contract) == [
        "three-1.2.3.AppImage",
        "manifest-linux.json",
    ]
    assert resolve_release_assets.asset_names("1.2.3", contract) == [
        "one-1.2.3.zip",
        "two-1.2.3.zip",
        "manifest.json",
        "three-1.2.3.AppImage",
        "manifest-linux.json",
    ]
    assert resolve_release_assets.manifest_asset_names(contract) == (
        "manifest.json",
        "manifest-linux.json",
    )


def test_the_default_contract_does_not_depend_on_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The producers call channel_assets() with no path from any directory, so the
    # default must resolve against the repository rather than the caller's cwd.
    monkeypatch.chdir(tmp_path)

    assert resolve_release_assets.channel_assets("windows", "1.2.3") == [
        "baluffo-portable-1.2.3.zip",
        "baluffo-ship-1.2.3.zip",
        "baluffo-desktop-update-manifest.json",
    ]
    assert resolve_release_assets.channel_assets("linux", "1.2.3") == [
        "Baluffo-1.2.3-x86_64.AppImage",
        "baluffo-desktop-update-manifest-linux.json",
    ]


def test_a_duplicate_window_asset_fails(tmp_path: Path) -> None:
    contract = _use(
        tmp_path,
        {
            "windows": ["one-{version}.zip", "one-{version}.zip", "manifest.json"],
            "linux": ["three-{version}.AppImage", "manifest-linux.json"],
        },
    )
    try:
        resolve_release_assets.channel_assets("windows", "1.2.3", contract)
    except SystemExit as exc:
        assert "distinct" in str(exc)
    else:
        raise AssertionError("a duplicate Windows asset must fail closed")


def test_a_two_and_two_contract_fails(tmp_path: Path) -> None:
    contract = _use(
        tmp_path,
        {
            "windows": ["one-{version}.zip", "two-{version}.zip"],
            "linux": ["three-{version}.AppImage", "manifest-linux.json"],
        },
    )
    try:
        resolve_release_assets.channel_assets("windows", "1.2.3", contract)
    except SystemExit as exc:
        assert "3" in str(exc)
    else:
        raise AssertionError("a short channel must fail closed")


def test_a_string_contract_fails(tmp_path: Path) -> None:
    contract = _use(tmp_path, {"windows": "abc", "linux": "de"})
    try:
        resolve_release_assets.asset_names("1.2.3", contract)
    except SystemExit as exc:
        assert "list of names" in str(exc)
    else:
        raise AssertionError("a string contract must fail closed")
