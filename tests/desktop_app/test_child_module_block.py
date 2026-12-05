"""The child-mode module blocker hides only the modules it is told to."""

from __future__ import annotations

import importlib.util

from src.ship.child_module_block import (
    CHILD_HIDE_MODULES_ENV,
    hidden_module_names,
    install_hidden_modules,
)


def test_hidden_module_names_parses_the_switch() -> None:
    assert hidden_module_names(env={CHILD_HIDE_MODULES_ENV: " a , b ,, "}) == ("a", "b")
    assert hidden_module_names(env={CHILD_HIDE_MODULES_ENV: ""}) == ()
    assert hidden_module_names(env={}) == ()


def test_install_hidden_modules_reports_only_the_hidden_module_as_missing() -> None:
    original = importlib.util.find_spec
    try:
        installed = install_hidden_modules(env={CHILD_HIDE_MODULES_ENV: "scrapy_playwright"})
        assert installed == ("scrapy_playwright",)
        assert importlib.util.find_spec("scrapy_playwright") is None
        assert importlib.util.find_spec("scrapy_playwright.submodule") is None
        assert importlib.util.find_spec("json") is not None
        # A second install keeps the first wrapper instead of re-exposing the module.
        assert install_hidden_modules(env={CHILD_HIDE_MODULES_ENV: "scrapy_playwright"}) == (
            "scrapy_playwright",
        )
        assert importlib.util.find_spec("scrapy_playwright") is None
    finally:
        importlib.util.find_spec = original


def test_install_hidden_modules_without_names_changes_nothing() -> None:
    original = importlib.util.find_spec
    assert install_hidden_modules(env={}) == ()
    assert importlib.util.find_spec is original
