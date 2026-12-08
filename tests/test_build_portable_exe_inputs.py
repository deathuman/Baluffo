"""The portable cache fingerprint must cover every build input.

A cached EXE is keyed by this fingerprint. Omitting an input means an edit to it
silently reuses the previous artifact, which is how a bundler or release-asset
change could ship an EXE built by the old rule.
"""

from __future__ import annotations

from scripts.build_portable_exe import (
    BUILD_INPUT_FILES,
    CACHE_SCHEMA_VERSION,
    ROOT,
    _iter_build_input_paths,
)


def test_the_fingerprint_inputs_include_the_bundler_and_asset_contract() -> None:
    assert CACHE_SCHEMA_VERSION == 2
    declared = {
        "scripts/desktop_frontend_bundle.py",
        "scripts/build_desktop_frontend.mjs",
        "tools/resolve_release_assets.py",
        ".github/release-assets.json",
    }
    assert declared <= set(BUILD_INPUT_FILES)

    hashed = {path.relative_to(ROOT).as_posix() for path in _iter_build_input_paths()}
    assert declared <= hashed
