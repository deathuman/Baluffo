"""Browser fallback eligibility policy for static fetch failures.

DNS resolution, TLS validation, HTTP 5xx responses, JSON API URLs, and static
clock-budget failures are terminal for the browser lane: a browser cannot
resolve a hostname, repair a certificate, make a broken origin healthy, or
render a JSON endpoint. Keeping the policy here lets the failure classifier,
the queue builder, the queue reader, and the static browser callers agree.

The queue allowlist is narrower than "not non-browser-fixable": ``parse_error``
is a parser finding, not browser-retry evidence, and is excluded unless the
static queue allowlist names it.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qs, urlparse

from src.jobs.common.config import (
    DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
    STATIC_CLASSIFICATIONS_FOR_BROWSER_QUEUE,
)
from src.jobs.common.datetime_utils import parse_datetime
from src.jobs.text_utils import clean_text
from src.shared.failure_class import is_http_5xx_error_text

NON_BROWSER_FIXABLE_CLASSIFICATIONS = frozenset(
    {"dns_error", "ssl_certificate_error", "http_5xx", "server_error"}
)

_DNS_MARKERS = (
    "getaddrinfo failed",
    "name or service not known",
    "nodename nor servname provided",
    "temporary failure in name resolution",
    "no address associated with hostname",
    "name resolution",
    "err_name_not_resolved",
)
_TLS_MARKERS = (
    "certificate verify failed",
    "certificate_verify_failed",
    "certificate has expired",
    "certificate is not yet valid",
    "hostname mismatch",
    "unable to get local issuer certificate",
    "tlsv1 alert",
    "sslv3_alert",
    "ssl/tls alert",
    "[ssl:",
    "err_cert_",
    "tls error",
    "tls handshake failed",
    "ssl error",
    "ssl_error",
    "certificate error",
)
_NON_BROWSER_FIXABLE_ERROR_MARKERS = (
    *_DNS_MARKERS,
    *_TLS_MARKERS,
    "time_budget_exceeded",
    "time budget exceeded",
    "failure budget exceeded",
    "failure_budget_exceeded",
    "request deadline exceeded",
    "total batch deadline exceeded",
)
_JSON_API_QUERY_KEYS = frozenset({"format", "output", "alt"})
SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON = "source_cooldown_active"


def source_run_browser_fallback_block_reason(entry_report: Any) -> str:
    """Block a second browser attempt inside one multi-page source run."""
    if isinstance(entry_report, Mapping) and bool(entry_report.get("browserFallbackAttempted")):
        return SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    return ""


def claim_source_run_browser_fallback_attempt(entry_report: Any) -> str:
    """Mark the source run's one browser attempt, or return its block reason."""
    blocked = source_run_browser_fallback_block_reason(entry_report)
    if blocked:
        return blocked
    if isinstance(entry_report, dict):
        entry_report["browserFallbackAttempted"] = True
    return ""


def configured_browser_fallback_cooldown_minutes(runtime_payload: Any) -> int:
    """Cooldown duration configured for this pipeline run, defaulting when absent."""
    if isinstance(runtime_payload, Mapping) and "browserFallbackCooldownMinutes" in runtime_payload:
        raw = runtime_payload.get("browserFallbackCooldownMinutes")
        if raw is not None:
            try:
                return max(0, int(raw))
            except (TypeError, ValueError, OverflowError):
                pass
    return DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES


def is_http_5xx_error(error: Any) -> bool:
    return is_http_5xx_error_text(clean_text(error))


def is_dns_error(error: Any) -> bool:
    text = clean_text(error).lower()
    return any(marker in text for marker in _DNS_MARKERS)


def is_tls_error(error: Any) -> bool:
    text = clean_text(error).lower()
    return any(marker in text for marker in _TLS_MARKERS)


def is_json_api_url(url: Any) -> bool:
    """True for URLs that address a JSON/AJAX API, not an HTML listing page."""
    raw = clean_text(url)
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    path = (parsed.path or "").lower()
    if path.endswith(".json") or "/api/" in path or path.startswith("/api"):
        return True
    if "/graphql" in path or "/ajax/" in path:
        return True
    query = {key.lower(): values for key, values in parse_qs(parsed.query).items()}
    return any(
        key in query and any(clean_text(value).lower() == "json" for value in query[key])
        for key in _JSON_API_QUERY_KEYS
    )


def is_non_browser_fixable_failure(
    *, classification: Any = "", error: Any = "", url: Any = ""
) -> bool:
    """True when retrying the URL in a browser cannot fix the failure."""
    if clean_text(classification).lower() in NON_BROWSER_FIXABLE_CLASSIFICATIONS:
        return True
    if is_json_api_url(url):
        return True
    if is_http_5xx_error(error) or is_dns_error(error) or is_tls_error(error):
        return True
    text = clean_text(error).lower()
    return any(marker in text for marker in _NON_BROWSER_FIXABLE_ERROR_MARKERS)


def _non_browser_fixable_reason(*, classification: Any = "", error: Any = "") -> str:
    normalized_classification = clean_text(classification).lower()
    if normalized_classification == "dns_error" or is_dns_error(error):
        return "dns_error"
    if normalized_classification == "ssl_certificate_error" or is_tls_error(error):
        return "ssl_certificate_error"
    if normalized_classification in {"http_5xx", "server_error"} or is_http_5xx_error(error):
        return "http_5xx"
    if normalized_classification in NON_BROWSER_FIXABLE_CLASSIFICATIONS:
        return "non_browser_fixable"
    text = clean_text(error).lower()
    if any(marker in text for marker in _NON_BROWSER_FIXABLE_ERROR_MARKERS):
        return "non_browser_fixable"
    return ""


def browser_fallback_cooldown_until(
    source_state: Any,
    *,
    now: datetime | None = None,
) -> str:
    if not isinstance(source_state, dict):
        return ""
    until = parse_datetime(source_state.get("browserFallbackCooldownUntilAt"))
    if until is None:
        return ""
    now_dt = now or datetime.now(UTC)
    return until.isoformat() if until > now_dt else ""


def browser_fallback_block_reason(
    url: Any,
    *,
    error: Any = "",
    classification: Any = "",
    source_state: Any = None,
    now: datetime | None = None,
) -> str:
    """Return why a browser fallback must not start, or ``""`` when allowed."""
    if browser_fallback_cooldown_until(source_state, now=now):
        return SOURCE_BROWSER_FALLBACK_COOLDOWN_REASON
    if is_json_api_url(url):
        return "json_api_url"
    return _non_browser_fixable_reason(classification=classification, error=error)


def browser_fallback_decision(
    url: Any,
    error_text: Any,
    *,
    anti_bot_browser_retry: bool = False,
    source_state: Any = None,
    now: datetime | None = None,
) -> tuple[bool, str]:
    """Decide whether a static fetch error may use a browser fallback."""
    blocked = browser_fallback_block_reason(
        url, error=error_text, source_state=source_state, now=now
    )
    if blocked:
        return False, blocked
    err_str = str(error_text or "")
    err_lower = err_str.lower()
    linked_in_throttle = "linkedin" in f"{url} {err_str}".lower()
    if "403" in err_str:
        return True, "403"
    if anti_bot_browser_retry and ("429" in err_str or "too many requests" in err_lower):
        return True, "429"
    if linked_in_throttle and "429" in err_str:
        return True, "429"
    if "timeout" in err_lower or "timed out" in err_lower:
        return True, "timeout"
    return False, ""


def apply_source_browser_fallback_cooldown(
    entry: dict[str, Any],
    *,
    report: dict[str, Any],
    finished_at: str,
    cooldown_minutes: int = DEFAULT_BROWSER_FALLBACK_COOLDOWN_MINUTES,
) -> None:
    """Persist a per-source cooldown after a browser fallback attempt."""
    if bool(report.get("browserFallbackAttempted")):
        entry["browserFallbackLastAttemptAt"] = finished_at
        trigger = clean_text(report.get("browserFallbackTrigger"))
        if trigger:
            entry["browserFallbackTrigger"] = trigger
        if int(cooldown_minutes or 0) > 0:
            base = parse_datetime(finished_at) or datetime.now(UTC)
            entry["browserFallbackCooldownUntilAt"] = (
                base + timedelta(minutes=int(cooldown_minutes))
            ).isoformat()
            entry["browserFallbackCooldownReason"] = trigger or "browser_fallback"
        return
    if int(report.get("keptCount") or 0) > 0:
        entry.pop("browserFallbackCooldownUntilAt", None)
        entry.pop("browserFallbackCooldownReason", None)
        entry.pop("browserFallbackTrigger", None)


def is_browser_fallback_queue_eligible(
    *, classification: Any = "", error: Any = "", url: Any = ""
) -> bool:
    """Whether a failure may be written to or read from the browser queue.

    ``parse_error`` is not a browser-retry classification. It is accepted only
    if the documented static queue allowlist names it; an ordinary parser
    finding must stay a diagnostic instead of entering the next-run queue.
    """
    normalized_classification = clean_text(classification).lower()
    if normalized_classification == "parse_error" and (
        normalized_classification not in STATIC_CLASSIFICATIONS_FOR_BROWSER_QUEUE
    ):
        return False
    return not is_non_browser_fixable_failure(
        classification=normalized_classification,
        error=error,
        url=url,
    )
