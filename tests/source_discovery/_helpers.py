import asyncio
import contextlib
import importlib
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Any
from unittest import mock

from src import source_discovery as sd
from src import source_registry as sr
from src.source_discovery import config as discovery_config_module
from src.source_discovery import directory_audit
from src.source_discovery import gamesmap as gamesmap_adapter
from src.source_discovery import orchestrator as discovery_orchestrator
from src.source_discovery import url_patches as discovery_url_patches
from src.source_discovery.core import classify_probe_failure_stage
from src.source_discovery.provider_patterns import (
    likely_providers_for_seed,
    provider_reinforcement_score,
)
from src.source_discovery.reporting_candidates import stage_curated_seed_candidates
from src.source_discovery.schemas import DiscoveryReportSummarySchema
from src.source_discovery.web_search import async_fetch_text_httpx
from src.url_hosts import url_host_matches_domain
from tests.helpers.discovery_runtime import (
    override_discovery_config,
    override_discovery_runtime,
)
from tests.helpers.inline_discovery_builders import make_source_discovery__helpers_111
from tests.helpers.temp_paths import workspace_tmpdir

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures"
GENERATOR_DISABLED_DISCOVERY_CONFIG = {
    "gamesmap": {"enabled": False},
    "gameprog": {"enabled": False},
    "gamedevmap": {"enabled": False},
}


def _fixture_json(name: str):
    return json.loads((FIXTURES_DIR / name).read_text(encoding="utf-8"))


def _fixture_text(name: str) -> str:
    return (FIXTURES_DIR / name).read_text(encoding="utf-8")


def web_fetcher(url: str, _timeout_s: int) -> str:
    if url == "https://seed.example/careers":
        return '<a href="https://boards.greenhouse.io/seedstudio/jobs/1">Role</a>'
    if url_host_matches_domain(url, "duckduckgo.com"):
        return '<a href="https://search.example/careers">Careers</a>'
    if url == "https://search.example/careers":
        return '<a href="https://boards.greenhouse.io/searchstudio/jobs/1">Role</a>'
    raise RuntimeError(f"unexpected URL: {url}")


async def probe_that_outlives_the_deadline(
    row: dict[str, Any], timeout_s: int, *, fetcher: Any, **_kwargs: Any
) -> tuple[bool, int, str]:
    try:
        await fetcher(str(row.get("id")), timeout_s)
    except TimeoutError:
        pass
    await asyncio.sleep(10)
    return True, 1, ""


async def probe_calls_fetcher_once(
    row: dict[str, Any],
    timeout_s: int,
    *,
    fetcher: Any,
    **_kwargs: Any,
) -> tuple[bool, int, str]:
    await fetcher(f"https://example.invalid/{row.get('id')}", timeout_s)
    return True, 1, ""


def _gamesmap_next_payload_html(companies: list[dict[str, Any]]) -> str:
    payload = f'payload-start "companies":{json.dumps(companies, ensure_ascii=False)},"regions":[] payload-end'
    return (
        '<!DOCTYPE html><html lang="en"><body><script>'
        f"self.__next_f.push([1,{json.dumps(payload, ensure_ascii=False)}]);"
        "</script></body></html>"
    )


def discovery_config_without_generator_stages(**overrides: Any) -> dict[str, Any]:
    config = dict(GENERATOR_DISABLED_DISCOVERY_CONFIG)
    config.update(overrides)
    return config


def _directory_audit_result(provider=None, static=None, failures=None):
    return dict(
        providerCandidates=list(provider or []),
        staticCandidates=list(static or []),
        failures=list(failures or []),
    ), False


def web_audit_rows(
    *,
    name: str,
    studio_seeds: list[dict[str, object]],
    fetcher,
    include_seed_careers: bool,
    include_web_search: bool,
    max_queries: int = 18,
):
    with workspace_tmpdir(name) as root:
        artifact, _cache_hit = sd.run_web_search_directory_audit(
            5,
            studio_seeds=studio_seeds,
            include_seed_careers=include_seed_careers,
            include_web_search=include_web_search,
            config={"webSearch": make_source_discovery__helpers_111(str, root)},
            fetcher=fetcher,
            max_queries=max_queries,
        )
        return directory_audit.directory_audit_rows(artifact)


def write_web_search_browser_recovery_artifact(
    path: Path,
    *,
    schema_version: int,
    browser_candidates: list[dict[str, object]],
    summary: dict[str, object] | None = None,
    provider_candidates: list[dict[str, object]] | None = None,
    static_candidates: list[dict[str, object]] | None = None,
    browser_recovery: dict[str, object] | None = None,
) -> None:
    path.write_text(
        json.dumps(
            {
                "schemaVersion": schema_version,
                "adapter": "web_search",
                "summary": summary
                if summary is not None
                else {"browserRecoveryCandidates": len(browser_candidates)},
                "providerCandidates": list(provider_candidates or []),
                "staticCandidates": list(static_candidates or []),
                "browserRecoveryCandidates": list(browser_candidates),
                "browserRecovery": dict(browser_recovery or {}),
            }
        ),
        encoding="utf-8",
    )


@contextlib.contextmanager
def patch_empty_generator_stages(*, probe):
    with (
        mock.patch.object(
            discovery_orchestrator,
            "discover_sheet_directory_candidates",
            return_value=([], [], []),
        ),
        mock.patch.object(
            discovery_orchestrator,
            "discover_gamesmap_candidates",
            return_value=([], [], []),
        ),
        mock.patch.object(
            discovery_orchestrator,
            "discover_gameprog_candidates",
            return_value=([], [], []),
        ),
        mock.patch.object(
            discovery_orchestrator,
            "run_web_search_directory_audit",
            return_value=_directory_audit_result(),
        ),
        mock.patch.object(discovery_orchestrator, "async_probe_candidate", side_effect=probe),
    ):
        yield


__all__ = [
    "DiscoveryReportSummarySchema",
    "FIXTURES_DIR",
    "GENERATOR_DISABLED_DISCOVERY_CONFIG",
    "Path",
    "_directory_audit_result",
    "_fixture_json",
    "_fixture_text",
    "_gamesmap_next_payload_html",
    "async_fetch_text_httpx",
    "asyncio",
    "classify_probe_failure_stage",
    "discovery_config_without_generator_stages",
    "discovery_config_module",
    "discovery_orchestrator",
    "discovery_url_patches",
    "gamesmap_adapter",
    "importlib",
    "json",
    "likely_providers_for_seed",
    "mock",
    "os",
    "override_discovery_config",
    "override_discovery_runtime",
    "patch_empty_generator_stages",
    "probe_that_outlives_the_deadline",
    "provider_reinforcement_score",
    "sd",
    "sr",
    "stage_curated_seed_candidates",
    "sys",
    "threading",
    "time",
    "web_audit_rows",
    "web_fetcher",
    "write_web_search_browser_recovery_artifact",
    "workspace_tmpdir",
]
