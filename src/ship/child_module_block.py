"""Hide modules from a child script the packaged executable runs.

The packaged lane has to prove the shipped tree refuses a browser request when
``scrapy_playwright`` is missing, but the bundle ships the module, so its
absence cannot happen naturally. ``BALUFFO_CHILD_HIDE_MODULES`` names the
modules a child must not see. ``importlib.util.find_spec`` is the only hook
that can report an installed module as missing: a meta-path finder can only add
a spec, never remove the one site-packages resolves, and the shipped Scrapy
runner's probe is exactly ``importlib.util.find_spec(...) is None``.
"""

from __future__ import annotations

import importlib.util
import os
from importlib.machinery import ModuleSpec

CHILD_HIDE_MODULES_ENV = "BALUFFO_CHILD_HIDE_MODULES"
_HIDDEN_MARKER = "_baluffo_hidden_modules"


def hidden_module_names(*, env: dict[str, str] | None = None) -> tuple[str, ...]:
    """Return the module names ``BALUFFO_CHILD_HIDE_MODULES`` lists."""
    raw = str((env if env is not None else os.environ).get(CHILD_HIDE_MODULES_ENV) or "")
    return tuple(name.strip() for name in raw.split(",") if name.strip())


def install_hidden_modules(*, env: dict[str, str] | None = None) -> tuple[str, ...]:
    """Make ``find_spec`` report the hidden modules as missing; return their names.

    Idempotent: a second call keeps the first wrapper, so installing again
    cannot re-expose a module. No names installs nothing.
    """
    names = hidden_module_names(env=env)
    if not names:
        return names
    installed = getattr(importlib.util.find_spec, _HIDDEN_MARKER, None)
    if installed is not None:
        return tuple(str(name) for name in installed)
    hidden = frozenset(names)
    original = importlib.util.find_spec

    def find_spec(name: str, package: str | None = None) -> ModuleSpec | None:
        if name in hidden or name.split(".")[0] in hidden:
            return None
        return original(name, package)

    setattr(find_spec, _HIDDEN_MARKER, tuple(sorted(hidden)))
    importlib.util.find_spec = find_spec
    return tuple(sorted(hidden))
