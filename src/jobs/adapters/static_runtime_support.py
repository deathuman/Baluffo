"""Static adapter runtime support helpers.

AI boundary owns: static adapter runtime counters, browser fallback support, and fetch execution utilities.
AI boundary implement in: this file for shared static runtime support; site-specific plugins stay in plugins/static leaves.
AI boundary search before contracts: static runtime/listing/detail modules, static plugin runner, and jobs_static tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused static runtime tests.
"""

from __future__ import annotations

import math
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import ParseResult, urljoin, urlparse

from src.jobs.common.fetch import fetch_with_retries
from src.jobs.common.http import (
    HttpStatusError,
    default_fetch_text_with_response_headers,
)
from src.jobs.common.taxonomy import (
    assess_zero_extract,
    classification_context_from_source_detail,
    classify_zero_kept,
    map_error_to_failure_bucket,
)
from src.jobs.text_utils import clean_text, norm_text, normalize_url
from src.shared.utils import coerce_int, env_flag

from ...shared.failure_class import is_http_5xx_error_text
from ..common import config as common_config
from ..common.browser_fallback_policy import is_non_browser_fixable_failure
from .static_cookie_retry import (
    COOKIE_RETRY_MAX_HOPS,
    StaticCookieJar,
    cookie_retry_allowed_for_url,
)

# Bounded multi-hop redirect chain for static fetches. Two-hop www/port + trailing-slash
# chains (e.g. funovus.com/careers -> www.funovus.com:443/careers -> www.funovus.com/careers/)
# are common on CDN-fronted studio sites; four hops covers those chains while keeping the
# loop guard bounded.
_MAX_STATIC_REDIRECT_HOPS = 4

_INLINE_ASSET_SCHEMES = frozenset({"data", "blob"})


def parse_page_url(url: str) -> ParseResult | None:
    """``urlparse`` for page-controlled URLs that cannot abort a source.

    Careers pages embed unrendered templates such as ``https://[a-zA-Z0-9-]+``;
    ``urlparse`` raises ``ValueError: Invalid IPv6 URL`` on the bracket host. A
    caller that parses only to *sort* or *compare* must skip such text, not fail
    the board (gasketgames.com, 2026-12-09)."""
    try:
        return urlparse(url)
    except ValueError:
        return None


def is_fetchable_http_url(url: str) -> bool:
    """True only for absolute http(s) URLs with a host.

    Inline assets and other schemes are page content, never fetchable pages.
    """

    text = clean_text(url)
    if not text:
        return False
    parsed = parse_page_url(text)
    if parsed is None:
        return False
    return (parsed.scheme or "").lower() in {"http", "https"} and bool(parsed.hostname)


def safe_url_for_error(url: str) -> str:
    """A bounded, human-readable URL for fetch diagnostics.

    Inline assets carry their payload in the URL; replace them with a short marker.
    """

    text = clean_text(url)
    if not text:
        return ""
    try:
        parsed = urlparse(text)
    except ValueError:
        return "<unparseable URL>"
    scheme = (parsed.scheme or "").lower()
    if scheme in _INLINE_ASSET_SCHEMES:
        return f"<inline {scheme} URL ({len(text)} chars)>"
    if len(text) > 500:
        return f"{text[:497]}..."
    return text


def safe_page_urljoin(base: str, url: str) -> str:
    """Join a page-controlled href against the page URL without raising.

    Careers pages embed unrendered CMS/ATS template hrefs (e.g. Zoho's
    ``https://'+$ESAPI.encoder()...data['website']+'`` or Wix's bracket-host
    ``http://[cdn_template_directory]/...``). A bare ``urljoin`` raises ValueError
    on those shapes and, in listing/detail extraction, the exception is recorded
    as the source's entire failure — destroying the board's real yield. Page-
    controlled URLs that cannot be parsed are simply not links; return "" so the
    caller's ``normalize_url(...) or ""`` / falsy checks skip them like any other
    non-link text.
    """

    try:
        return urljoin(base, url)
    except ValueError:
        return ""


def classify_static_fetch_exception(
    exc: Exception | str,
    *,
    anti_bot_retry: bool = False,
    target_url: str = "",
) -> tuple[str, bool]:
    msg = str(exc or "")
    linked_in_throttle = "linkedin" in f"{target_url} {msg}".lower()
    classification = "error"
    if "HTTP 403" in msg:
        classification = "blocked_or_challenge"
    elif "HTTP 999" in msg:
        # LinkedIn's non-standard "request denied" is a block, not a broken page. It used to
        # fall through to "error", which read as "the board has no jobs" and retired the
        # board's evidence instead of retrying it: the Ironbelly sheet board oscillated
        # between 143 rows and a js_required/needs_review verdict purely on this status.
        if anti_bot_retry:
            classification = "anti_bot_or_challenge"
        else:
            classification = "blocked_or_challenge"
    elif "HTTP 429" in msg or "Too Many Requests" in msg:
        if anti_bot_retry:
            classification = "anti_bot_or_challenge"
        elif linked_in_throttle:
            classification = "blocked_or_challenge"
        else:
            classification = "rate_limited"
    elif any(
        token in msg.lower()
        for token in (
            "certificate_verify_failed",
            "certificate verify failed",
            "hostname mismatch",
            "[ssl:",
        )
    ):
        # A TLS certificate failure is not a timeout. Retrying or escalating to
        # a browser cannot repair a hostname mismatch, and reporting it as a
        # timeout sends operators to the wrong fix (Liquid Swords, 2026-11-04).
        classification = "ssl_certificate_error"
    elif "Network error" in msg or "timed out" in msg or "Timeout" in msg:
        classification = "timeout"
    return classification, (
        classification in common_config.STATIC_CLASSIFICATIONS_FOR_BROWSER_QUEUE
        and not is_non_browser_fixable_failure(
            classification=classification, error=msg, url=target_url
        )
    )


def is_static_fetch_fallback_exception(exc: Exception) -> bool:
    if isinstance(exc, (HttpStatusError, OSError)):
        return True
    if not isinstance(exc, RuntimeError):
        return False
    msg = str(exc or "")
    return is_http_5xx_error_text(msg) or any(
        token in msg
        for token in (
            "HTTP 4",
            "HTTP 5",
            "HTTP Error 4",
            "HTTP Error 5",
            "Network error",
            "Too Many Requests",
            "timed out",
            "Timeout",
        )
    )


def fetch_static_html_or_none(
    fetch_text: Callable[[str, int], str],
    url: str,
    timeout_s: int,
) -> str | None:
    try:
        return fetch_text(url, timeout_s)
    except OSError:
        return None
    except RuntimeError as exc:
        if not is_static_fetch_fallback_exception(exc):
            raise
        return None


@dataclass(frozen=True)
class StaticSourceRuntimeConfig:
    static_profile: str
    static_detail_concurrency: int
    static_source_time_budget_s: int
    low_yield_detail_cap: int
    very_low_yield_detail_cap: int
    uncapped_deep_static: bool
    listing_only_hosts: list[str]
    default_path_tokens: list[str]
    default_query_keys: list[str]
    # Failure-only comma, not a source deadline -- see STATIC_FAILURE_BUDGET_DEFAULT_S.
    # Last field on purpose: the dataclass predates it and every existing construction
    # site passes keywords, so a default keeps those call sites unchanged.
    static_failure_budget_s: int = 60


@dataclass(frozen=True)
class StaticHtmlFetchRequest:
    normalized_url: str
    fetch_url: str
    timeout_s: int
    retries: int
    # Absolute ``time.perf_counter`` deadline for the whole source, so redirect
    # hops and retries stop together instead of each getting a fresh timeout.
    source_deadline_monotonic: float | None = None


def _static_redirect_error(source_url: str, target_url: str) -> str:
    """The refusal message for an unsafe static redirect, carrying its classification.

    Every remaining unsafe shape is still refused and the fetch still fails. The refusal says
    **what it found**, because one message previously covered four different situations -- bad
    scheme, credentials, cross-site, and https downgrade -- and a reader of the fetch report
    could not tell a studio that moved to an applicant-tracking platform from one that closed
    or one whose server dropped to http.

    Measured on the live 0.3.008 run, 135 rows carried this error: 5 cross-site to a known
    platform, 118 cross-site to a host no platform owns (closures, rebrands, acquisitions),
    and 12 same-site https downgrades. Same-site https-to-http downgrades are now followed;
    the remaining refusals still carry their diagnosis, and only the first is a platform
    migration.

    The classification is imported lazily and defensively. This module sits under
    ``jobs/adapters`` while the classifier lives in ``source_discovery``, which is a layering
    edge: importing at module scope would make static fetching depend on discovery being
    importable. A failure here degrades to the old bare message rather than breaking the fetch.
    """
    try:
        from src.source_discovery.redirect_classification import (
            MIGRATION,
            classify_cross_site_redirect,
        )
    except Exception:  # pragma: no cover - defensive, see docstring
        return f"Unsafe static redirect from {source_url} to {target_url}"

    verdict = classify_cross_site_redirect(source_url, target_url)
    message = f"Unsafe static redirect from {source_url} to {target_url}"
    if verdict.kind == MIGRATION:
        tenant = verdict.tenant or "unknown"
        return f"{message} [platform_migration adapter={verdict.adapter} tenant={tenant}]"
    return f"{message} [{verdict.kind}]"


def is_terminal_static_redirect(error: Exception | str) -> bool:
    """True for a refused cross-site redirect that says the board left its site.

    Only ``site_gone_or_moved`` is terminal. A ``platform_migration`` still has an
    adapter to register against and an ``insecure_downgrade`` refusal is a scheme
    problem, so both keep the ordinary per-page failure handling. A board that
    redirects to another site is done, though: continuing reads the new owner's pages,
    which is how Coldwood spent 198 s on two budget timeouts over stillfront.com.

    The tag is read off the message ``_static_redirect_error`` writes, so this stays a
    string check on an existing contract rather than a second classification pass. The
    import is lazy for the same layering reason as that helper.
    """
    message = str(error or "")
    if "Unsafe static redirect" not in message:
        return False
    try:
        from src.source_discovery.redirect_classification import SITE_GONE
    except Exception:  # pragma: no cover - defensive, see _static_redirect_error
        return False
    return f"[{SITE_GONE}]" in message


class StaticHtmlFetcher:
    _REDIRECT_STATUS_CODES = {301, 302, 303, 307, 308}

    def __init__(
        self,
        *,
        fetch_text: Callable[[str, int], str],
        timeout_s: int,
        retries: int,
        backoff_s: float,
    ) -> None:
        self._fetch_text = fetch_text
        self._timeout_s = int(timeout_s or 1)
        self._retries = max(0, int(retries or 0))
        self._backoff_s = float(backoff_s)
        self._fetch_cache: dict[str, str] = {}
        self._fetch_cache_lock = threading.Lock()
        self._source_deadline_monotonic: float | None = None

    def set_source_deadline(self, deadline_monotonic: float | None) -> None:
        """Attach the source's absolute wall-clock deadline to every fetch it makes."""
        self._source_deadline_monotonic = (
            float(deadline_monotonic) if deadline_monotonic is not None else None
        )

    def build_request(
        self,
        url: str,
        *,
        remaining_budget_s: float | None = None,
        retries_override: int | None = None,
    ) -> StaticHtmlFetchRequest | None:
        normalized = normalize_url(url)
        if not normalized:
            raw = clean_text(url)
            scheme = ""
            if raw:
                try:
                    scheme = (urlparse(raw).scheme or "").lower()
                except ValueError:
                    scheme = ""
            if scheme and scheme not in {"http", "https"}:
                # Inline-asset URIs (data:, blob:, tel:, ...) are page content,
                # never fetchable listing pages. A data:image href that leaked
                # into registry pages (CarX, 2026-09-07) cost a 'URL too long'
                # fetch error every pass; refuse instead of fetching.
                return None
            normalized = raw
        if not normalized or not is_fetchable_http_url(normalized):
            return None
        fetch_url = normalized
        effective_timeout_s = self._timeout_s
        effective_retries = max(
            0, int(retries_override if retries_override is not None else self._retries)
        )
        if remaining_budget_s is not None:
            remaining = float(max(0.0, remaining_budget_s))
            if remaining < 1.0:
                return None
            effective_timeout_s = min(
                effective_timeout_s,
                max(1, int(math.ceil(remaining))),
            )
            if remaining <= float(effective_timeout_s) * float(max(1, effective_retries + 1)):
                effective_retries = 0
        return StaticHtmlFetchRequest(
            normalized_url=normalized,
            fetch_url=fetch_url,
            timeout_s=effective_timeout_s,
            retries=effective_retries,
            source_deadline_monotonic=self._source_deadline_monotonic,
        )

    def _safe_redirect_url(self, source_url: str, location: str) -> str:
        clean_location = clean_text(location)
        if not clean_location:
            raise RuntimeError(f"HTTP redirect missing Location for {source_url}")
        raw_source = clean_text(source_url)
        raw_target = urljoin(raw_source, clean_location)
        parsed = urlparse(raw_target)
        source = urlparse(normalize_url(source_url) or source_url)
        source_host = (source.hostname or "").lower()
        target_host = (parsed.hostname or "").lower()
        source_site = self._registrable_site(source_host)
        target_site = self._registrable_site(target_host)

        if parsed.scheme not in {"http", "https"} or parsed.username or parsed.password:
            raise RuntimeError(_static_redirect_error(raw_source, raw_target))
        if not source_site or source_site != target_site:
            raise RuntimeError(_static_redirect_error(raw_source, raw_target))
        # A same-site https -> http hop is allowed. The site check above still
        # refuses a downgrade across sites, and the scheme check above keeps
        # non-http(s) targets refused.
        if raw_target == raw_source:
            raise RuntimeError(f"Static redirect loop for {source_url}")
        return raw_target

    @staticmethod
    def _registrable_site(host: str) -> str:
        """Registrable domain (eTLD+1) so same-owner subdomains compare equal."""
        clean = (host or "").strip().lower().rstrip(".")
        if not clean:
            return ""
        try:
            from src.source_discovery.rebrand_detection import _registered_domain

            registered = _registered_domain(clean)
            if registered:
                return registered
        except Exception:
            pass
        try:
            from src.jobs.adapters.static_listing_pagination import _registrable_domain

            return _registrable_domain(clean)
        except Exception:
            return clean[4:] if clean.startswith("www.") else clean

    def _fetch_hop_chain(
        self,
        request: StaticHtmlFetchRequest,
        capture_headers: dict[str, str] | None = None,
    ) -> tuple[str, set[str], bool]:
        """Follow safe same-site redirects; returns (text, visited, was_cached).

        Raises RuntimeError("Static redirect loop ...") on a same-URL
        round-trip and RuntimeError("Static redirect chain exceeded ...")
        after the bounded hop count — the pre-S4 behavior, unchanged.

        ``capture_headers`` receives the validators of the final response only:
        a redirect hop's headers describe the redirect, not the page, so they are
        captured per hop and adopted only when that hop answered with the body.
        """
        current_url = request.fetch_url
        visited = {request.normalized_url}
        for _hop in range(_MAX_STATIC_REDIRECT_HOPS):
            hop_capture: dict[str, str] | None = {} if capture_headers is not None else None
            try:
                text = fetch_with_retries(
                    current_url,
                    self._fetch_text,
                    request.timeout_s,
                    request.retries,
                    self._backoff_s,
                    capture_headers=hop_capture,
                    deadline_monotonic=request.source_deadline_monotonic,
                )
                if capture_headers is not None and hop_capture:
                    capture_headers.update(hop_capture)
                return text, visited, False
            except HttpStatusError as exc:
                if int(exc.code) not in self._REDIRECT_STATUS_CODES:
                    raise
                redirect_url = self._safe_redirect_url(current_url, exc.location)
                if redirect_url in visited:
                    raise RuntimeError(f"Static redirect loop for {request.fetch_url}") from exc
                visited.add(redirect_url)
                with self._fetch_cache_lock:
                    cached_redirect = self._fetch_cache.get(redirect_url)
                if cached_redirect is not None:
                    return cached_redirect, visited, True
                current_url = redirect_url
        raise RuntimeError(f"Static redirect chain exceeded for {request.fetch_url}")

    def _cookie_jar_retry_fetch(
        self, request: StaticHtmlFetchRequest
    ) -> tuple[str, set[str], bool]:
        """S4 retry lane: re-run the redirect chain honoring Set-Cookie.

        Single attempt per hop (no retries/backoff), one extra hop budget for
        the geo round-trip, and the loop/chain errors re-raised with a retry
        marker so a cookie that fails to break the loop still reads as a
        redirect-loop failure (never a new success/failure class).
        """
        jar = StaticCookieJar()
        current_url = request.fetch_url
        visited = {request.normalized_url}
        retry_headers = dict(common_config.DEFAULT_HTTP_HEADERS)
        for _hop in range(COOKIE_RETRY_MAX_HOPS):
            headers = dict(retry_headers)
            cookie_header = jar.cookie_header(current_url)
            if cookie_header:
                headers["Cookie"] = cookie_header
            hop_timeout_s = request.timeout_s
            if request.source_deadline_monotonic is not None:
                remaining_s = float(request.source_deadline_monotonic) - float(time.perf_counter())
                if remaining_s < 1.0:
                    raise TimeoutError("time_budget_exceeded")
                hop_timeout_s = effective_timeout_for_remaining_budget(
                    timeout_s=request.timeout_s,
                    remaining_budget_s=remaining_s,
                )
            try:
                text, response_headers = default_fetch_text_with_response_headers(
                    current_url, hop_timeout_s, headers=headers
                )
                return text, visited, False
            except HttpStatusError as exc:
                if int(exc.code) not in self._REDIRECT_STATUS_CODES:
                    raise
                had_cookie = bool(cookie_header)
                jar.absorb(current_url, exc.headers)
                # _safe_redirect_url itself raises the loop error on a
                # same-URL bounce; resolve that case here so the geo-cookie
                # round-trip can continue with the freshly absorbed cookie.
                location = clean_text(exc.location)
                if location and urljoin(current_url, location) == current_url:
                    redirect_url = current_url
                else:
                    redirect_url = self._safe_redirect_url(current_url, exc.location)
                if redirect_url in visited:
                    if had_cookie or "set-cookie" not in exc.headers:
                        raise RuntimeError(
                            f"Static redirect loop for {request.fetch_url}"
                            " (cookie-jar retry exhausted)"
                        ) from exc
                    # Cookie-less round-trip at the retry lane's first hop: the
                    # base lane cannot carry a cookie, so this is exactly the
                    # geo-cookie shape — continue; the next hop sends the
                    # freshly absorbed cookie.
                    current_url = redirect_url
                    continue
                visited.add(redirect_url)
                current_url = redirect_url
        raise RuntimeError(
            f"Static redirect chain exceeded for {request.fetch_url} (cookie-jar retry exhausted)"
        )

    def fetch_html_cached(
        self,
        url: str,
        *,
        remaining_budget_s: float | None = None,
        retries_override: int | None = None,
        capture_headers: dict[str, str] | None = None,
    ) -> tuple[str, bool]:
        request = self.build_request(
            url,
            remaining_budget_s=remaining_budget_s,
            retries_override=retries_override,
        )
        if request is None:
            return "", False
        with self._fetch_cache_lock:
            cached = self._fetch_cache.get(request.normalized_url)
        if cached is not None:
            return cached, True
        try:
            text, visited, was_cached = self._fetch_hop_chain(request, capture_headers)
        except RuntimeError as loop_error:
            # S4: a same-URL redirect round-trip is the geo/consent-cookie
            # shape (Astrum class) ONLY on allowlisted hosts behind the opt-in
            # flag; everything else keeps the pre-S4 loop error.
            retry_applicable = "Static redirect loop" in str(
                loop_error
            ) and cookie_retry_allowed_for_url(request.fetch_url)
            if not retry_applicable:
                raise
            text, visited, was_cached = self._cookie_jar_retry_fetch(request)
        with self._fetch_cache_lock:
            for visited_url in visited:
                self._fetch_cache.setdefault(visited_url, text)
        return text, was_cached


# The per-source static fetch ceiling, in seconds (2026-10-06: raised from 25).
#
# A board that exhausts its pages returns immediately, so this is a ceiling rather than a
# wait -- the ~40% of boards with genuinely nothing to offer are unaffected by raising it.
# What it does bound is the boards that *do* have openings and were being cut off
# mid-fetch, which the report then filed as `time_budget_exceeded` failures: 134 rows on a
# live 0.3.008 run, and 14 on the isolated run where raising it to 90s converted 11 boards
# to real collections.
#
# The `uncapped` preset overrides this with 180s in `bridge/task_launch_fetcher_args.py`,
# which is why 25s was the outlier and 90s is a realignment rather than a new limit.
STATIC_SOURCE_TIME_BUDGET_DEFAULT_S = 90

# Seconds a static source may spend in *failed* attempts while it has produced nothing.
#
# The 2026-10-29 counterbalanced block measured the slow regime's cost as failure time: the
# same 522-532 sources failed in every arm, but 56-76 of them stalled past 60 s in the slow
# arms against 12 in the fast one, and error seconds ran 5.8-16.2 ks. The per-source budget
# above does not bound that: pagination earns up to the measured 120 s extension ceiling on
# discovery and is never revoked, so a multi-page board that stops making progress can sit
# past its base clock -- exactly the 526 s / 409 s / 345 s stalls in the capture.
#
# 60 s is the replayed best point: it removes 14-17% of a slow arm's wall and 0.7% of a fast
# arm's, and touches only rows whose ``fetchedCount`` was 0 in 4/4 arms. Applied only while
# the source has kept no job, so it can never abandon a board that was going to yield work.
# 0 disables it.
STATIC_FAILURE_BUDGET_DEFAULT_S = 60


def build_static_source_runtime_config(static_detail_concurrency: int) -> StaticSourceRuntimeConfig:
    static_profile = (
        norm_text(os.getenv("BALUFFO_STATIC_DETAIL_HEURISTICS_PROFILE"))
        or common_config.DEFAULT_STATIC_DETAIL_HEURISTICS_PROFILE
    )
    uncapped_deep_static = bool(
        norm_text(os.getenv("BALUFFO_UNCAPPED_DEEP_STATIC")) in {"1", "true", "yes", "on"}
    )
    detail_concurrency = max(
        1, int(static_detail_concurrency or common_config.DEFAULT_STATIC_DETAIL_CONCURRENCY)
    )
    # `coerce_int` rather than bare `int()`: an unparseable value here used to raise
    # ValueError out of the config builder and take the whole fetch down with it, so a
    # mistyped environment variable failed the run instead of falling back to the default.
    raw_low_yield_detail_cap = coerce_int(
        os.getenv("BALUFFO_STATIC_LOW_YIELD_DETAIL_CAP"), 12, minimum=0, maximum=2**31 - 1
    )
    raw_very_low_yield_detail_cap = coerce_int(
        os.getenv("BALUFFO_STATIC_VERY_LOW_YIELD_DETAIL_CAP"), 6, minimum=0, maximum=2**31 - 1
    )
    if uncapped_deep_static:
        low_yield_detail_cap = max(0, raw_low_yield_detail_cap)
        very_low_yield_detail_cap = max(0, raw_very_low_yield_detail_cap)
    else:
        low_yield_detail_cap = max(4, raw_low_yield_detail_cap)
        very_low_yield_detail_cap = max(2, raw_very_low_yield_detail_cap)
    default_path_tokens = ["/job/", "/jobs/", "/jobdetail/"]
    default_query_keys = ["job_id"]
    if static_profile == "broad":
        default_path_tokens.extend(["/career/", "/careers/", "/position/", "/positions/"])
        default_query_keys.extend(["gh_jid", "jid", "jobid"])
    return StaticSourceRuntimeConfig(
        static_profile=static_profile,
        static_detail_concurrency=detail_concurrency,
        # Failure time only: a board that fetched nothing may burn this long in failed
        # attempts before the source is abandoned with its usual error row.
        static_failure_budget_s=coerce_int(
            os.getenv("BALUFFO_STATIC_FAILURE_BUDGET_S"),
            STATIC_FAILURE_BUDGET_DEFAULT_S,
            minimum=0,
            maximum=2**31 - 1,
        ),
        # 90s, not 25s (2026-10-06). The 25s default starved boards that were mid-fetch when
        # the clock expired, and the report filed them as failures -- `time_budget_exceeded` --
        # so a configured limit read as 134 broken boards on a live run. Raising it to 90s,
        # changing nothing else, moved time_budget errors from 14 to 1 on the isolated run and
        # converted 11 boards to real collections; the other 6 stopped timing out and
        # confirmed empty.
        #
        # The `uncapped` preset already ran at 180s via
        # `bridge/task_launch_fetcher_args.py`, so this brings the default path in line with
        # behaviour the project already shipped rather than introducing a new limit. The
        # budget is a ceiling, not a wait: a board with nothing to offer still returns as soon
        # as its pages are exhausted, so raising it costs nothing for the 40% of boards that
        # are genuinely empty.
        static_source_time_budget_s=coerce_int(
            os.getenv("BALUFFO_STATIC_SOURCE_TIME_BUDGET_S"),
            STATIC_SOURCE_TIME_BUDGET_DEFAULT_S,
            minimum=5,
            maximum=2**31 - 1,
        ),
        low_yield_detail_cap=low_yield_detail_cap,
        very_low_yield_detail_cap=very_low_yield_detail_cap,
        uncapped_deep_static=uncapped_deep_static,
        # ponytail: heavy outlier hosts (603 MiB peak on en.moonton.com) are
        # forced listing-only so detail fanout (4×20 MiB) cannot amplify the peak.
        listing_only_hosts=[
            clean_text(part).lower()
            for part in (
                os.getenv("BALUFFO_STATIC_LISTING_ONLY_HOSTS")
                or "hrmos.co,www.riotgames.com,careers.activision.com,en.moonton.com,carx-online.com,targem.ru,lazyapply.com,koeitecmo.vn,shapeshiftergames.com,chessiverse.com,facepunch.com,doradogames.com"
            ).split(",")
            if clean_text(part)
        ],
        default_path_tokens=default_path_tokens,
        default_query_keys=default_query_keys,
    )


def build_static_source_deadline(*, source_started: float, source_budget_s: int) -> float:
    return float(source_started) + max(1.0, float(int(source_budget_s or 0)))


# Measured cap for pagination budget extension, replacing the fixed 6-page cap.
# Basis: the 2026-09-15 calibration measured PlayStation (7 pages, 441 details)
# needing ~141 s; at the then-default 25 s base budget that is 141 - 25 = 116 s
# of extra time, rounded up to a 120 s ceiling. nexon (3 pages) needed ~27 s.
STATIC_PAGINATION_BUDGET_EXTENSION_MAX_S = 120


def static_pagination_budget_extension_enabled() -> bool:
    """Kill switch: ``BALUFFO_STATIC_PAGINATION_BUDGET_EXTENSION`` (default on)."""
    return env_flag("BALUFFO_STATIC_PAGINATION_BUDGET_EXTENSION", True)


def pagination_budget_extension_s(*, pages_discovered: int, base_budget_s: int) -> int:
    """Extra source-budget seconds earned by discovered pagination pages.

    The per-source time budget predates pagination-follow (2026-09-15
    full-pass finding): a 7-page board cannot finish inside the pre-pagination
    25s budget, so the run truncates and its un-fetched tail relies on the
    lifecycle preserve shield. Each discovered continuation page earns one
    ``base_budget_s`` unit, bounded by the measured 120 s ceiling rather than a
    fixed page count. Live calibration: PlayStation (7 pages, 441 details)
    needs ~141 s -> 25 + 116 = 141 s fits the ceiling; nexon (3 pages) needs
    ~27 s -> 25 + 2x25 = 75 s.
    """

    pages = max(0, int(pages_discovered))
    base = max(1, int(base_budget_s or 0))
    if pages <= 0:
        return 0
    if not static_pagination_budget_extension_enabled():
        return 0
    return min(STATIC_PAGINATION_BUDGET_EXTENSION_MAX_S, pages * base)


def remaining_static_source_budget_s(*, deadline_monotonic: float) -> float:
    return max(0.0, float(deadline_monotonic) - float(time.perf_counter()))


def static_source_budget_exhausted(*, deadline_monotonic: float, reserve_s: float = 0.0) -> bool:
    return remaining_static_source_budget_s(deadline_monotonic=deadline_monotonic) <= max(
        0.0, float(reserve_s)
    )


TIME_BUDGET_EXCEEDED_ERROR = "time_budget_exceeded"
_HARD_DEADLINE_ERROR_TOKENS = ("request deadline exceeded", "total batch deadline exceeded")

STATIC_DEADLINE_REQUEST_CAP = "request_cap"
STATIC_DEADLINE_SOURCE_BUDGET = "source_budget"
STATIC_DEADLINE_BATCH_DEADLINE = "batch_deadline"


def static_deadline_kind(text: str) -> str:
    """Name the clock that stopped a static fetch, in report-attribution terms.

    The source row's ``error`` stays the canonical ``time_budget_exceeded`` so
    every existing consumer keeps keying on one token. This separates the three
    clocks that can produce it -- the per-request cap, the source budget, and
    the page-batch deadline -- for the additive ``deadlineKind`` field, so a
    live run is attributable without parsing free-text errors.
    """

    lowered = str(text or "").lower()
    if "total batch deadline exceeded" in lowered:
        return STATIC_DEADLINE_BATCH_DEADLINE
    if "request deadline exceeded" in lowered:
        return STATIC_DEADLINE_REQUEST_CAP
    if TIME_BUDGET_EXCEEDED_ERROR in lowered or "time budget exceeded" in lowered:
        return STATIC_DEADLINE_SOURCE_BUDGET
    return ""


def remember_static_deadline_kind(report: dict[str, Any], text: str) -> str:
    """Keep a deadline kind observed before the error text is normalized.

    ``static_deadline_error_token`` collapses both hard deadlines into
    ``time_budget_exceeded``, which no longer says which clock fired. Recorders
    call this with the raw exception text so finalization can attribute it to
    the request cap or the page-batch deadline instead of defaulting to the
    source budget.
    """

    kind = static_deadline_kind(text)
    if kind:
        report["deadlineKind"] = kind
    return kind


def stamp_static_deadline_kind(report: dict[str, Any], text: str) -> str:
    """Attach the deadline kind to a report, or clear a stale kind.

    Finalization may run after a source recovered from an earlier deadline
    failure; clearing keeps ``deadlineKind`` describing the clock, if any, that
    actually ended the source. A bare ``time_budget_exceeded`` token is
    ambiguous because normalization erased the raw clock text, so a kind already
    remembered by the recorder wins over that token.
    """

    observed_kind = clean_text(report.get("deadlineKind"))
    kind = static_deadline_kind(text)
    if (
        observed_kind
        and str(text or "").strip() == TIME_BUDGET_EXCEEDED_ERROR
        and kind == STATIC_DEADLINE_SOURCE_BUDGET
    ):
        kind = observed_kind
    if kind:
        report["deadlineKind"] = kind
    else:
        report.pop("deadlineKind", None)
    return kind


def static_deadline_error_token(text: str) -> str:
    """Collapse a hard-deadline abort into the static report's canonical token.

    The source clock already reports ``time_budget_exceeded`` when a fetch is
    refused at the budget boundary. The request deadline and the page-batch
    deadline are the same wall clock firing from inside a fetch instead, and
    they used to leak ``request deadline exceeded (15s)`` /
    ``total batch deadline exceeded (2s)`` into the final source report, so the
    same truncated board was filed under three different errors. The precise
    deadline is carried in the additive ``deadlineKind`` field by
    ``static_deadline_kind``; the source row keeps the one error token every
    consumer keys on. Other failures keep their original text.
    """

    message = str(text or "")
    lowered = message.lower()
    if TIME_BUDGET_EXCEEDED_ERROR in lowered:
        return message
    if any(token in lowered for token in _HARD_DEADLINE_ERROR_TOKENS):
        return TIME_BUDGET_EXCEEDED_ERROR
    return message


def effective_timeout_for_remaining_budget(
    *,
    timeout_s: int,
    remaining_budget_s: float | None,
) -> int:
    if remaining_budget_s is None:
        return max(1, int(timeout_s or 1))
    remaining = float(max(0.0, remaining_budget_s))
    if remaining < 1.0:
        return 0
    return max(1, min(max(1, int(timeout_s or 1)), int(math.ceil(remaining))))


def build_static_entry_report(
    *, source: dict[str, Any], source_name: str, pages: list[str], company: str
) -> dict[str, Any]:
    return {
        "adapter": "static",
        "studio": clean_text(source.get("studio")) or company or source_name,
        "name": source_name,
        "sourceId": clean_text(source.get("id")),
        "pages": list(pages),
        "status": "ok",
        "fetchedCount": len(pages),
        "keptCount": 0,
        "error": "",
        "browserEscalationEligible": False,
        "browserEscalationEnabled": False,
        "browserFallbackAttempted": False,
        "browserFallbackUsed": False,
        "browserFallbackAttemptError": "",
        "browserFallbackSkippedReason": "",
        "deadListingPageCount": 0,
        "pagesFetched": 0,
        "totalReported": 0,
        "collected": 0,
        "paginationTruncated": False,
        "paginationPagesNotFetched": 0,
        "externalDetailLinksCapped": 0,
        "detailPagesDeferredByTimeSlice": 0,
        "loss": {
            "staticNonJobUrlRejected": 0,
            "staticDuplicateLinkRejected": 0,
            "staticDetailParseEmpty": 0,
            "staticDeadListingPageRejected": 0,
        },
        "stats": {
            "candidate_links_found": 0,
            "detail_fetch_failed": 0,
            "detail_pages_visited": 0,
            "jobs_emitted": 0,
            "fetch_cache_hits": 0,
            "detail_yield_percent": 0,
            "domain_gate_wait_ms": 0,
            "domain_gate_wait_count": 0,
            "listing_fetch_ms": 0,
            "listing_browser_fallbacks": 0,
            "listing_batch_count": 0,
            "listing_pages_fetched": 0,
            "pagination_pages_discovered": 0,
            "pagination_pages_not_fetched": 0,
            "listing_terminal_reason": "",
            # ponytail: pre-extraction listing work (three playwright-fallback passes
            # plus the zero-kept guard's re-read). Booked so it stops being the
            # unbooked remainder of a source's duration; see static_listing_runner
            # _prepare_listing_htmls and static_zero_kept_guard _fetch_listing_bodies.
            "listing_prepare_ms": 0,
            "candidate_extraction_ms": 0,
            "detail_fetch_ms": 0,
            "detail_batch_count": 0,
            "detail_pages_skipped_by_adaptive_stop": 0,
            "detail_pages_deferred_by_time_slice": 0,
            "detail_candidates_capped": 0,
            "external_detail_links_capped": 0,
            "detail_skipped_by_listing_fingerprint": 0,
            "dead_listing_pages_rejected": 0,
        },
        "deadListingPageExamples": [],
    }


def update_source_detail_taxonomy(
    source_detail: dict[str, Any],
    *,
    include_browser_escalation: bool = True,
    skip_dead_listing: bool = False,
) -> dict[str, Any]:
    """Update failureBucket and zeroKeptClassification based on current state."""
    original_classification = norm_text(source_detail.get("classification"))
    context = classification_context_from_source_detail(source_detail)
    if int(source_detail.get("keptCount", 0)) == 0 and source_detail.get("status") != "excluded":
        if original_classification == "dead_listing_page" and not skip_dead_listing:
            source_detail["zeroKeptClassification"] = classify_zero_kept(context).value
            source_detail["browserEscalationEligible"] = False
            source_detail.pop("browserEscalationEligibilityReason", None)
            source_detail["failureBucket"] = map_error_to_failure_bucket(context).value
            return source_detail
        assessment = assess_zero_extract(context)
        source_detail["zeroKeptClassification"] = classify_zero_kept(context).value
        browser_eligible = False
        browser_reason = ""
        if assessment.diagnosis.value in {"js_required", "anti_bot_or_challenge"}:
            browser_eligible = True
            browser_reason = assessment.diagnosis.value
        elif assessment.diagnosis.value == "needs_review" and bool(
            source_detail.get("browserFallbackRecommended")
        ):
            browser_eligible = True
            browser_reason = "needs_review_high_value"
        if include_browser_escalation:
            source_detail["browserEscalationEligible"] = browser_eligible
            if browser_eligible:
                source_detail["browserEscalationEligibilityReason"] = browser_reason
        should_migrate = (
            norm_text(source_detail.get("status")) == "ok"
            or "no jobs extracted" in norm_text(source_detail.get("error"))
            or norm_text(source_detail.get("classification"))
            in {
                "ok_no_jobs",
                "fetch_ok_extract_zero",
                "parser_stale",
                "needs_review",
                "empty_confirmed",
            }
            or assessment.diagnosis.value != "needs_review"
        ) and original_classification != "dead_listing_page"
        if should_migrate:
            source_detail["classification"] = assessment.diagnosis.value
            source_detail["browserFallbackRecommended"] = (
                assessment.browser_fallback_recommended
                and not is_non_browser_fixable_failure(
                    classification=source_detail.get("classification"),
                    error=source_detail.get("error"),
                )
            )
            context = classification_context_from_source_detail(source_detail)
    if is_non_browser_fixable_failure(
        classification=source_detail.get("classification"),
        error=source_detail.get("error"),
    ):
        source_detail["browserFallbackRecommended"] = False
        if "browserEscalationEligible" in source_detail:
            source_detail["browserEscalationEligible"] = False
    source_detail["failureBucket"] = map_error_to_failure_bucket(context).value
    return source_detail


def build_static_html_fetcher(
    *,
    fetch_text: Callable[[str, int], str],
    timeout_s: int,
    retries: int,
    backoff_s: float,
) -> StaticHtmlFetcher:
    return StaticHtmlFetcher(
        fetch_text=fetch_text,
        timeout_s=timeout_s,
        retries=retries,
        backoff_s=backoff_s,
    )
