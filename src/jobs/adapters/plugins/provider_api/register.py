"""Register provider API plugins with the default registry.

All runner logic has been extracted into focused modules:
- greenhouse_runner.py
- teamtailor_runner.py
- dover_runner.py
- json_feed.py
- html_board.py

AI boundary owns: provider API plugin registration and adapter ID wiring.
AI boundary implement in: this file for provider plugin registration only; runner behavior stays in provider_api leaves.
AI boundary search before contracts: plugin registry, provider runners, and adapter registration tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused provider registration tests.
"""

from __future__ import annotations

from typing import Any

from src.jobs.adapters import provider_personio as _provider_personio
from src.jobs.adapters import provider_structured_listing as _provider_structured_listing
from src.jobs.adapters.plugins import default_registry
from src.jobs.adapters.plugins.types import SimpleAdapterPlugin

from .dayforce import run_dayforce_sources_source
from .dover_runner import _run_dover_sources
from .greenhouse_runner import _run_greenhouse_boards
from .html_board import _html_board_plugin
from .json_feed import _json_feed_plugin
from .oracle_hcm import run_oracle_hcm_sources_source
from .phenom import run_phenom_sources_source
from .teamtailor_runner import _run_teamtailor_sources

_REGISTERED = False


def _register_provider_adapter(name: str, priority: int, run_fn: Any) -> None:
    default_registry.register(
        SimpleAdapterPlugin(
            name=name,
            family="provider_api",
            priority=priority,
            can_handle_fn=lambda ctx: ctx.family == "provider_api" and ctx.adapter_key == name,
            run_fn=run_fn,
        )
    )


def ensure_registered() -> None:
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    _register_provider_adapter("greenhouse_boards", 10, _run_greenhouse_boards)
    _register_provider_adapter("teamtailor_sources", 20, _run_teamtailor_sources)
    default_registry.register(_json_feed_plugin("lever"))
    default_registry.register(_json_feed_plugin("workable"))
    default_registry.register(_json_feed_plugin("smartrecruiters"))
    default_registry.register(_json_feed_plugin("recruitee"))
    default_registry.register(_json_feed_plugin("pinpoint"))
    _register_provider_adapter(
        "personio_sources", 55, _provider_personio.run_personio_sources_source
    )
    _register_provider_adapter("phenom_sources", 56, run_phenom_sources_source)
    _register_provider_adapter(
        "bamboohr_sources", 56, _provider_structured_listing.run_bamboohr_sources_source
    )
    _register_provider_adapter("oracle_hcm_sources", 56, run_oracle_hcm_sources_source)
    _register_provider_adapter("dayforce_sources", 56, run_dayforce_sources_source)
    _register_provider_adapter(
        "workday_sources", 56, _provider_structured_listing.run_workday_sources_source
    )
    default_registry.register(_html_board_plugin("breezy"))
    default_registry.register(_html_board_plugin("jazzhr"))
    # Ashby reads its posting API, not the rendered board: the board page is
    # client-rendered and serves no `/job/` anchors, so the HTML path kept 0 for
    # every registered Ashby board. The API is what the page renders from.
    default_registry.register(_json_feed_plugin("ashby"))
    # Dover reads its careers-page API, not the rendered board: the board page is
    # client-rendered and serves no job anchors. It is not a JsonFeedSpec because a
    # board needs two requests -- the slug endpoint yields the client_id the jobs
    # endpoint is keyed on -- so it carries its own runner.
    _register_provider_adapter("dover_sources", 56, _run_dover_sources)
