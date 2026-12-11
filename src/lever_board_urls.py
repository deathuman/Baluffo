"""Resolve the Lever deployment that serves a board and the URL its API is read from.

Lever runs two deployments. A board on ``jobs.eu.lever.co`` is not on the global
``api.lever.co``: that endpoint answers 404 "Document not found" for the same
account. Quantic Dream is the measured case (EU board, 1 opening, global API 404,
EU API 200).

Both the static runner's route mapper and discovery's provider inference resolve
the deployment here, because a route built against the wrong deployment 404s.
Before this leaf the two paths could disagree about the same board.

This module is a leaf: it imports nothing from ``src.jobs`` or
``src.source_discovery`` so either side can depend on it without an import cycle.
"""

from __future__ import annotations

LEVER_GLOBAL_API_BASE = "https://api.lever.co"
LEVER_EU_API_BASE = "https://api.eu.lever.co"
LEVER_GLOBAL_BOARD_HOST = "jobs.lever.co"
LEVER_EU_BOARD_HOST = "jobs.eu.lever.co"


def is_eu_lever_host(host: object) -> bool:
    """True when ``host`` is Lever's EU deployment or a subdomain of it."""
    lowered = str(host or "").strip().lower().removeprefix("www.")
    return lowered == "eu.lever.co" or lowered.endswith(".eu.lever.co")


def lever_api_base_url(host: object) -> str:
    """Lever's global API base, or its EU base for a board served in the EU region."""
    return LEVER_EU_API_BASE if is_eu_lever_host(host) else LEVER_GLOBAL_API_BASE


def lever_api_url(host: object, account: str) -> str:
    """The postings JSON for ``account`` on the deployment that serves ``host``."""
    return f"{lever_api_base_url(host)}/v0/postings/{account}?mode=json"


def lever_board_url(host: object, account: str) -> str:
    """The board page on the deployment that serves ``host``."""
    page_host = LEVER_EU_BOARD_HOST if is_eu_lever_host(host) else LEVER_GLOBAL_BOARD_HOST
    return f"https://{page_host}/{account}"
