"""Fake HTTP client transports for jobs transport tests."""

from __future__ import annotations

from typing import Any


class ScriptedRedirectClient:
    """Client stand-in that pops scripted outcomes and records each request call."""

    def __init__(self, outcomes: list[Any]) -> None:
        self.outcomes = outcomes
        self.calls: list[tuple[str, str]] = []

    def request(self, method: str, url: str) -> Any:
        self.calls.append((method, url))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def close(self) -> None:
        return None
