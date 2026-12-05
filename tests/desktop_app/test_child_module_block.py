"""The child-mode module blocker hides only the modules it is told to."""

from __future__ import annotations

import importlib.util

from src.shared.playwright_stats import SCRAPY_PLAYWRIGHT_MODULE
from src.ship.desktop_app.child_module_block import install_hidden_modules

BROWSER_HANDLER_MODULE = SCRAPY_PLAYWRIGHT_MODULE


def test_install_hidden_modules_reports_only_the_hidden_module_as_missing() -> None:
    original = importlib.util.find_spec
    try:
        installed = install_hidden_modules((BROWSER_HANDLER_MODULE,))
        assert installed == (BROWSER_HANDLER_MODULE,)
        assert importlib.util.find_spec(BROWSER_HANDLER_MODULE) is None
        assert importlib.util.find_spec(f"{BROWSER_HANDLER_MODULE}.submodule") is None
        assert importlib.util.find_spec("json") is not None
        # The same names keep the first wrapper instead of re-wrapping it.
        assert install_hidden_modules((BROWSER_HANDLER_MODULE,)) == (BROWSER_HANDLER_MODULE,)
        assert importlib.util.find_spec(BROWSER_HANDLER_MODULE) is None
    finally:
        importlib.util.find_spec = original


def test_install_hidden_modules_merges_a_later_module_into_the_hidden_set() -> None:
    original = importlib.util.find_spec
    try:
        install_hidden_modules((BROWSER_HANDLER_MODULE,))
        assert importlib.util.find_spec("json") is not None
        installed = install_hidden_modules(("scrapy",))
        assert installed == tuple(sorted((BROWSER_HANDLER_MODULE, "scrapy")))
        assert importlib.util.find_spec(BROWSER_HANDLER_MODULE) is None
        assert importlib.util.find_spec("scrapy") is None
        assert importlib.util.find_spec("json") is not None
    finally:
        importlib.util.find_spec = original


def test_install_hidden_modules_without_names_changes_nothing() -> None:
    original = importlib.util.find_spec
    assert install_hidden_modules(()) == ()
    assert install_hidden_modules(("  ",)) == ()
    assert importlib.util.find_spec is original
