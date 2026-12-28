from __future__ import annotations

from collections.abc import Callable
from typing import Any

from src.jobs.adapters.plugins.static._runner import (
    SimpleStaticPlugin,
    parse_domain_profile_jobpostings,
    simple_static_run,
)
from src.jobs.adapters.plugins.types import AdapterPluginContext
from src.jobs.models import RawJob


def can_handle(ctx: AdapterPluginContext) -> bool:
    identity = (ctx.source_identity or "").strip().lower()
    return identity in ("supercell.com", "www.supercell.com")


_supercell_run = simple_static_run(
    spec=SimpleStaticPlugin(
        source_id="supercell",
        default_company="Supercell",
        playwright_on_fetch_error=True,
        playwright_on_js_shell=True,
        parser_stale_hint="supercell_listing_empty",
    ),
    parse_html=parse_domain_profile_jobpostings,
)


def run(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
    pages: list[str],
    source_row: dict[str, Any],
    parse_jobpostings_from_html: Callable[..., list[dict[str, Any]]] | None = None,
    try_playwright: Callable[[str, int], tuple[str, str]] | None = None,
    **kwargs: Any,
) -> list[RawJob]:
    return _supercell_run(
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
        pages=pages,
        source_row=source_row,
        parse_jobpostings_from_html=parse_jobpostings_from_html,
        try_playwright=try_playwright,
        **kwargs,
    )
