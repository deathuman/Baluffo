#!/usr/bin/env python3
"""Validate and resolve the five release asset names from the shared contract.

`build-portable-exe.yml` and `build-linux.yml` publish three Windows and two
Linux assets, the release workflow stages and confirms all five, and
`tools/verify_release.py` checks the published set. They all read
`.github/release-assets.json`; this module validates it once, so a string,
short, duplicate or extra-channel contract fails closed wherever it is read
instead of publishing fewer than five assets.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / ".github" / "release-assets.json"
CHANNELS = {"windows": 3, "linux": 2}


def _contract(contract_path: Path) -> dict[str, list[str]]:
    data: Any = json.loads(contract_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise SystemExit("the release contract must be a JSON object")
    if set(data) != set(CHANNELS):
        raise SystemExit("the release contract must declare exactly windows and linux")
    contract: dict[str, list[str]] = {}
    for channel, count in CHANNELS.items():
        names = data[channel]
        if not isinstance(names, list) or not all(isinstance(name, str) for name in names):
            raise SystemExit(f"the {channel} release assets must be a list of names")
        if len(names) != count:
            raise SystemExit("the contract must keep 3 Windows and 2 Linux release assets")
        if len(set(names)) != count:
            raise SystemExit(f"the {channel} release assets must be distinct")
        contract[channel] = names
    return contract


def _expand(channel: str, version: str, contract: dict[str, list[str]]) -> list[str]:
    names = [pattern.format(version=version) for pattern in contract[channel]]
    if len(set(names)) != len(names):
        raise SystemExit(f"the {channel} release assets must be distinct")
    return names


def channel_assets(channel: str, version: str, contract_path: Path = CONTRACT) -> list[str]:
    return _expand(channel, version, _contract(contract_path))


def asset_names(version: str, contract_path: Path = CONTRACT) -> list[str]:
    contract = _contract(contract_path)
    names = [name for channel in CHANNELS for name in _expand(channel, version, contract)]
    if len(set(names)) != len(names):
        raise SystemExit("the release assets must be distinct")
    return names


def manifest_asset_names(contract_path: Path = CONTRACT) -> tuple[str, ...]:
    contract = _contract(contract_path)
    names = tuple(name for names in contract.values() for name in names if name.endswith(".json"))
    if not names:
        raise SystemExit("the release contract must declare the update manifests")
    return names


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--channel", choices=tuple(CHANNELS), required=True)
    parser.add_argument("--version", required=True)
    args = parser.parse_args()
    for name in channel_assets(args.channel, args.version):
        print(name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
