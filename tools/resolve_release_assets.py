#!/usr/bin/env python3
"""Resolve one channel's release asset names from the shared contract.

`build-portable-exe.yml` and `build-linux.yml` publish three Windows and two
Linux assets. Both used to read `.github/release-assets.json` themselves, and
the Windows here-string piped to Python did not propagate a failure: a missing
or short contract left the upload paths empty and the channel uploaded `dist/`
itself. This resolver fails closed on a missing, mis-shaped or duplicate
contract and exits non-zero, so the caller's step fails instead.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / ".github" / "release-assets.json"
CHANNELS = {"windows": 3, "linux": 2}


def channel_assets(channel: str, version: str, contract_path: Path = CONTRACT) -> list[str]:
    contract = json.loads(contract_path.read_text(encoding="utf-8"))
    if set(contract) != set(CHANNELS):
        raise SystemExit("the release contract must declare exactly windows and linux")
    for name, count in CHANNELS.items():
        if len(contract[name]) != count:
            raise SystemExit(f"the contract must keep {count} {name} release assets")
        if len(set(contract[name])) != count:
            raise SystemExit(f"the {name} release assets must be distinct")
    names = [pattern.format(version=version) for pattern in contract[channel]]
    if len(set(names)) != len(names):
        raise SystemExit(f"the {channel} release assets must be distinct")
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
