"""
Static plugin for cdprojektred.com careers. Fetches listing and parses with
parse_jobpostings_from_html. Uses try_playwright when provided on fetch failure
or JS shell so JS-rendered content can be extracted.
"""

from __future__ import annotations

from src.jobs.adapters.plugins.static._runner import (
    SimpleStaticPlugin,
    parse_generic_jobpostings,
    simple_static_run,
    static_identity_handler,
)

_SPEC = SimpleStaticPlugin(
    source_id="cdprojektred",
    default_company="CD Projekt Red",
    fallback_source="cdprojektred",
    playwright_on_fetch_error=True,
    playwright_on_js_shell=True,
    require_generic_parser=True,
)


can_handle = static_identity_handler("cdprojektred.com", "www.cdprojektred.com")


run = simple_static_run(_SPEC, parse_generic_jobpostings)
