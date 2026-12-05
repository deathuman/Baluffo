"""Hide modules from a child script the packaged executable runs.

The packaged lane has to prove the shipped tree refuses a browser request when
``scrapy_playwright`` is missing, but the bundle ships the module, so its
absence cannot happen naturally. ``--hide-modules`` names the modules the child
script must see as not installed. ``importlib.util.find_spec`` is the only hook
that can report an installed module as missing: a meta-path finder can only add
a spec, never remove the one site-packages resolves, and the shipped Scrapy
runner's probe is exactly ``importlib.util.find_spec(...) is None``.
"""

from __future__ import annotations

import importlib.util
from importlib.machinery import ModuleSpec

_HIDDEN_MARKER = "_baluffo_hidden_modules"


def install_hidden_modules(names: tuple[str, ...]) -> tuple[str, ...]:
    """Make ``find_spec`` report ``names`` as missing; return the hidden names.

    Idempotent for the same names, and a later call with new names adds them
    to the hidden set, so a second caller cannot silently re-expose a module
    the first one hid. No names installs nothing.
    """
    requested = tuple(name.strip() for name in names if name.strip())
    if not requested:
        return ()
    installed = getattr(importlib.util.find_spec, _HIDDEN_MARKER, None)
    hidden = frozenset(requested).union(str(name) for name in installed or ())
    if installed is not None and hidden == frozenset(str(name) for name in installed):
        return tuple(sorted(hidden))
    original = importlib.util.find_spec

    def find_spec(name: str, package: str | None = None) -> ModuleSpec | None:
        if name in hidden or name.split(".")[0] in hidden:
            return None
        return original(name, package)

    setattr(find_spec, _HIDDEN_MARKER, tuple(sorted(hidden)))
    importlib.util.find_spec = find_spec
    return tuple(sorted(hidden))
