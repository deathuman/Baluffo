# Config reader helpers extracted from web_search_candidates.py.
# All pure — no coordinator import.

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from . import config as config_module
from .audit_config import audit_artifact_path, audit_ttl_minutes, config_section, int_config_value
from .config import DEFAULT_DISCOVERY_CONFIG
from .directory_page_recovery import resolve_recovery_url_limit


# pure — reads config key
def _web_search_config_section(config: dict[str, Any] | None) -> dict[str, Any]:
    return config_section(
        config,
        "webSearch",
        defaults=dict(DEFAULT_DISCOVERY_CONFIG.get("webSearch") or {}),
    )


# pure — reads config key
def _web_search_audit_path(config: dict[str, Any] | None) -> Path:
    cfg = _web_search_config_section(config)
    return audit_artifact_path(
        cfg,
        default_filename="web-search-discovery-audit.json",
    )


# pure — reads config key
def _web_search_audit_ttl_minutes(config: dict[str, Any] | None) -> int:
    return audit_ttl_minutes(_web_search_config_section(config))


# pure — reads config key
def _web_search_recovery_enabled(config: dict[str, Any] | None) -> bool:
    cfg = _web_search_config_section(config)
    return bool(cfg.get("activeAuditRecoveryEnabled", True))


# pure — reads config key
def _web_search_recovery_url_limit(config: dict[str, Any] | None) -> int:
    return resolve_recovery_url_limit(_web_search_config_section(config))


# pure — reads config key
def _web_search_max_queries(config: dict[str, Any] | None) -> int:
    return int_config_value(
        _web_search_config_section(config),
        "maxQueries",
        default=24,
    )


# pure — reads config key
def _web_search_max_links_per_query(config: dict[str, Any] | None) -> int:
    return int_config_value(
        _web_search_config_section(config),
        "maxLinksPerQuery",
        default=8,
    )


# strategy factory — browser recovery batch wrapper
def _web_search_browser_recovery_batch_size(config: dict[str, Any] | None) -> int:
    return int_config_value(
        _web_search_config_section(config),
        "browserRecoveryBatchSize",
        default=50,
    )


# pure — reads config key
def _web_search_browser_recovery_max_batches(config: dict[str, Any] | None) -> int:
    return int_config_value(
        _web_search_config_section(config),
        "browserRecoveryMaxBatchesPerRun",
        default=1,
    )


# pure — reads config key
def _web_search_browser_recovery_concurrency(config: dict[str, Any] | None) -> int:
    return int_config_value(
        _web_search_config_section(config),
        "browserRecoveryConcurrency",
        default=2,
        minimum=1,
    )


# pure — reads config key
def _web_search_seed_window(studio_seeds: list[dict[str, Any]], max_queries: int) -> int:
    """How many seeds a run consumes, so the cursor advances by what it used."""
    from .web_search_scan import build_web_search_queries

    if not studio_seeds or max_queries <= 0:
        return 0
    queries = build_web_search_queries(studio_seeds, max_queries=max_queries)
    used = {str(seed.get("studio") or "") for _query, seed in queries}
    return max(1, len(used)) if used else max(1, min(len(studio_seeds), max_queries // 2))


def _cursor_payload(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _cursor_int(payload: dict[str, Any], key: str) -> int | None:
    try:
        return int(payload.get(key) or 0)
    except (TypeError, ValueError):
        return None


def load_web_search_seed_offset(total: int, *, freshness_minutes: int = 0) -> int:
    """Read the rotation cursor, clamped to the current catalog size.

    A cursor written inside the audit TTL still describes the *previous* window:
    the fresh artifact that window produced can be reused instead of querying the
    next window on every call. After the TTL the new offset starts the next slice.
    """
    if total <= 0:
        return 0
    payload = _cursor_payload(Path(config_module.WEB_SEARCH_SEED_CURSOR_PATH))
    offset = _cursor_int(payload, "offset")
    if offset is None:
        return 0
    if freshness_minutes > 0:
        previous = _cursor_int(payload, "previousOffset")
        advanced_at = str(payload.get("advancedAt") or "").strip()
        if previous is not None and advanced_at:
            try:
                age = datetime.now(UTC) - datetime.fromisoformat(advanced_at)
            except (TypeError, ValueError):
                age = None
            if age is not None and age.total_seconds() < freshness_minutes * 60:
                return max(0, previous) % total
    return max(0, offset) % total


def save_web_search_seed_offset(offset: int, total: int, *, previous_offset: int = 0) -> None:
    """Best-effort cursor write; a read-only data dir must not fail the scan."""
    if total <= 0:
        return
    path = Path(config_module.WEB_SEARCH_SEED_CURSOR_PATH)
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(
                {
                    "offset": max(0, int(offset)) % total,
                    "previousOffset": max(0, int(previous_offset)) % total,
                    "advancedAt": datetime.now(UTC).isoformat(),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
    except (OSError, ValueError):
        return


def rotate_studio_seeds(studio_seeds: list[dict[str, Any]], offset: int) -> list[dict[str, Any]]:
    """Rotate the list so a bounded query budget drains the backlog."""
    total = len(studio_seeds)
    if total <= 1:
        return list(studio_seeds)
    start = max(0, int(offset)) % total
    return [*studio_seeds[start:], *studio_seeds[:start]]


def _web_search_browser_recovery_timeout_s(
    config: dict[str, Any] | None,
    timeout_s: int,
) -> int:
    configured = int_config_value(
        _web_search_config_section(config),
        "browserRecoveryTimeoutSeconds",
        default=15,
        minimum=1,
    )
    return max(1, min(max(1, int(timeout_s)), configured))
