"""Safe, bounded direct-link availability checks.

The validator deliberately returns compact evidence only. It never stores page
content, authenticated state, response headers, or transport exception text.
"""

from __future__ import annotations

import ipaddress
import json
import socket
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any
from urllib.parse import parse_qsl, urlencode, urljoin, urlparse, urlunparse

import httpx

from src.jobs.common.datetime_utils import parse_datetime
from src.shared.utils import now_iso

_REDIRECT_CODES = {301, 302, 303, 307, 308}
_TRANSIENT_CODES = {403, 408, 425, 429}
_ANTI_BOT_MARKERS = (
    "cf-chl-",
    "cloudflare ray id",
    "captcha",
    "verify you are human",
    "access denied",
    "unusual traffic",
)
_CLOSED_MARKERS = (
    "this job is no longer available",
    "this position has been filled",
    "this position is no longer available",
    "job posting has expired",
    "the job you are looking for is no longer open",
)
_AMBIGUOUS_CLOSED_MARKERS = (
    "job not found",
    "position closed",
    "posting removed",
    "opportunity is no longer available",
)
_GENERIC_CAREER_SEGMENTS = {"careers", "jobs", "search", "openings", "opportunities"}
_AUTH_SEGMENTS = {"login", "signin", "sign-in", "auth", "account"}
_APPLY_MARKERS = ("apply now", "apply for this job", "submit application")
_APPLY_TARGET_MARKERS = ("apply", "application")


@dataclass(frozen=True)
class _ApplicationAction:
    tag: str
    target: str
    label: str


class _JobPageParser(HTMLParser):
    """Extract bounded visible text and structured job/apply signals."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._hidden_depth = 0
        self._job_schema_depth = 0
        self._visible_size = 0
        self._schema_size = 0
        self.visible_parts: list[str] = []
        self.application_actions: list[_ApplicationAction] = []
        self.job_schema_parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        name = tag.casefold()
        attributes = {str(key).casefold(): str(value or "") for key, value in attrs}
        if name in {"script", "style", "template", "noscript"}:
            if name == "script" and "ld+json" in attributes.get("type", "").casefold():
                self._job_schema_depth = self._hidden_depth + 1
            self._hidden_depth += 1
            return
        if name in {"a", "form"} and self._hidden_depth == 0:
            target = attributes.get("href" if name == "a" else "action", "")
            label = " ".join(
                (attributes.get("aria-label", ""), attributes.get("title", ""))
            ).casefold()
            target_text = target.casefold()
            if target and (
                any(marker in label for marker in _APPLY_MARKERS)
                or any(marker in target_text for marker in _APPLY_TARGET_MARKERS)
            ):
                self.application_actions.append(
                    _ApplicationAction(tag=name, target=target, label=label)
                )

    def handle_endtag(self, tag: str) -> None:
        if tag.casefold() in {"script", "style", "template", "noscript"}:
            if self._job_schema_depth == self._hidden_depth:
                self._job_schema_depth = 0
            self._hidden_depth = max(0, self._hidden_depth - 1)

    def handle_data(self, data: str) -> None:
        if self._job_schema_depth and self._job_schema_depth == self._hidden_depth:
            if self._schema_size < 100_000:
                value = data[: 100_000 - self._schema_size]
                self.job_schema_parts.append(value)
                self._schema_size += len(value)
            return
        if self._hidden_depth == 0 and data.strip():
            if self._visible_size < 200_000:
                value = data.strip()[: 200_000 - self._visible_size]
                self.visible_parts.append(value)
                self._visible_size += len(value)


@dataclass(frozen=True)
class _JobPageSignals:
    visible_text: str
    application_actions: tuple[_ApplicationAction, ...]
    job_postings: tuple[dict[str, Any], ...]


def _job_postings_from_value(value: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    pending = [value]
    while pending and len(found) < 20:
        current = pending.pop()
        if isinstance(current, list):
            pending.extend(current[:100])
            continue
        if not isinstance(current, dict):
            continue
        raw_type = current.get("@type")
        types = raw_type if isinstance(raw_type, list) else [raw_type]
        if any(str(item or "").casefold() == "jobposting" for item in types):
            found.append(dict(current))
        for key in ("@graph", "mainEntity", "itemListElement"):
            nested = current.get(key)
            if isinstance(nested, (dict, list)):
                pending.append(nested)
    return found


def _parsed_job_postings(parts: list[str]) -> tuple[dict[str, Any], ...]:
    found: list[dict[str, Any]] = []
    for raw in parts[:20]:
        try:
            payload = json.loads(raw)
        except (TypeError, ValueError):
            continue
        found.extend(_job_postings_from_value(payload))
        if len(found) >= 20:
            break
    return tuple(found[:20])


def _page_signals(value: str) -> _JobPageSignals:
    parser = _JobPageParser()
    try:
        parser.feed(str(value or "")[:500_000])
        parser.close()
    except (AssertionError, ValueError):
        pass
    return _JobPageSignals(
        visible_text=" ".join(parser.visible_parts).casefold(),
        application_actions=tuple(parser.application_actions[:50]),
        job_postings=_parsed_job_postings(parser.job_schema_parts),
    )


@dataclass(frozen=True)
class DirectResponse:
    status: int
    final_url: str
    text: str = ""


def _public_http_url(value: str) -> bool:
    parsed = urlparse(str(value or "").strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username:
        return False
    host = parsed.hostname.casefold()
    if host in {"localhost", "localhost.localdomain"} or host.endswith(".local"):
        return False
    try:
        addresses = {row[4][0] for row in socket.getaddrinfo(host, parsed.port or 443)}
    except OSError:
        return False
    for address in addresses:
        try:
            ip = ipaddress.ip_address(address)
        except ValueError:
            return False
        if not ip.is_global:
            return False
    return bool(addresses)


def _evidence(
    *,
    kind: str,
    confidence: str,
    source: str,
    checked_at: str,
    http_status: int | None = None,
    failed_host: str = "",
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "kind": kind,
        "confidence": confidence,
        "checkedAt": checked_at,
        "source": source,
    }
    if isinstance(http_status, int) and 100 <= http_status <= 599:
        row["httpStatus"] = http_status
    host = str(failed_host or "").strip().casefold()
    if host:
        row["failedHost"] = host
    return row


def _is_generic_career_destination(value: str) -> bool:
    path = (urlparse(value).path or "").strip("/").casefold()
    if not path:
        return True
    segments = [segment for segment in path.split("/") if segment]
    return len(segments) == 1 and segments[0] in _GENERIC_CAREER_SEGMENTS


def _is_auth_destination(value: str) -> bool:
    segments = {
        segment.casefold()
        for segment in (urlparse(value).path or "").strip("/").split("/")
        if segment
    }
    return bool(segments & _AUTH_SEGMENTS)


def _provider_detail_family(value: str) -> str:
    parsed = urlparse(value)
    host = (parsed.hostname or "").casefold()
    segments = [segment for segment in (parsed.path or "").strip("/").split("/") if segment]
    if host in {"boards.greenhouse.io", "job-boards.greenhouse.io"}:
        if len(segments) >= 3 and segments[-2].casefold() == "jobs":
            return "greenhouse"
    if host == "jobs.lever.co" and len(segments) >= 2:
        return "lever"
    if host == "jobs.ashbyhq.com" and len(segments) >= 2:
        return "ashby"
    if host.endswith(".myworkdayjobs.com") and any(
        segment.casefold() == "job" for segment in segments
    ):
        return "workday"
    if host == "jobs.smartrecruiters.com" and len(segments) >= 3:
        return "smartrecruiters"
    if (
        host.endswith(".bamboohr.com")
        and len(segments) >= 2
        and segments[-2].casefold() == "careers"
    ):
        return "bamboohr"
    if host.endswith(".breezy.hr") and len(segments) >= 2 and segments[0].casefold() == "p":
        return "breezy"
    return ""


def _canonical_url_identity(value: str) -> str:
    parsed = urlparse(str(value or "").strip())
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return ""
    host = parsed.hostname.casefold()
    port = parsed.port
    netloc = host if port in {None, 80, 443} else f"{host}:{port}"
    path = (parsed.path or "/").rstrip("/") or "/"
    query = urlencode(sorted(parse_qsl(parsed.query, keep_blank_values=True)))
    return urlunparse((parsed.scheme.casefold(), netloc, path, "", query, ""))


def _redirect_preserves_posting_identity(original_url: str, final_url: str) -> bool:
    original = _canonical_url_identity(original_url)
    final = _canonical_url_identity(final_url)
    if not original or not final:
        return False
    if original == final:
        return True

    original_parsed = urlparse(original)
    final_parsed = urlparse(final)
    if (
        original_parsed.netloc == final_parsed.netloc
        and original_parsed.path.casefold() == final_parsed.path.casefold()
    ):
        return True

    original_family = _provider_detail_family(original_url)
    final_family = _provider_detail_family(final_url)
    if not original_family or original_family != final_family:
        return False
    if original_family != "greenhouse" and original_parsed.hostname != final_parsed.hostname:
        return False
    original_identity = _provider_posting_identity(original_family, original_url)
    final_identity = _provider_posting_identity(final_family, final_url)
    return bool(original_identity) and original_identity == final_identity


def _provider_has_posting_application_action(
    provider_family: str,
    actions: tuple[_ApplicationAction, ...],
    *,
    checked_url: str,
) -> bool:
    if not provider_family:
        return False
    checked = urlparse(checked_url)
    checked_host = (checked.hostname or "").casefold()
    checked_path = (checked.path or "/").rstrip("/") or "/"
    checked_identity = _provider_posting_identity(provider_family, checked_url)
    if not checked_identity:
        return False
    for action in actions:
        target = urlparse(urljoin(checked_url, action.target))
        if (target.hostname or "").casefold() != checked_host:
            continue
        target_path = (target.path or "/").rstrip("/") or "/"
        target_evidence = " ".join(
            (target_path, target.query, target.fragment, action.label)
        ).casefold()
        has_apply_action = any(marker in target_evidence for marker in _APPLY_TARGET_MARKERS)
        target_identity = _provider_posting_identity(provider_family, target.geturl())
        same_posting = target_path.casefold() == checked_path.casefold() or (
            bool(target_identity) and target_identity == checked_identity
        )
        if has_apply_action and same_posting:
            return True
    return False


def _identity_after_marker(segments: list[str], marker: str) -> tuple[str, ...]:
    if marker not in segments:
        return ()
    index = segments.index(marker)
    return tuple(segments[index + 1 :])


def _greenhouse_posting_identity(segments: list[str]) -> tuple[str, ...]:
    if "jobs" not in segments:
        return ()
    index = segments.index("jobs")
    return (
        (segments[index - 1], segments[index + 1])
        if index > 0 and index + 1 < len(segments)
        else ()
    )


def _provider_posting_identity(provider_family: str, value: str) -> tuple[str, ...]:
    segments = [segment.casefold() for segment in urlparse(value).path.split("/") if segment]
    while segments and segments[-1] in _APPLY_TARGET_MARKERS:
        segments.pop()
    if provider_family == "greenhouse":
        return _greenhouse_posting_identity(segments)
    if provider_family in {"lever", "ashby"} and len(segments) >= 2:
        return tuple(segments[:2])
    if provider_family == "workday":
        return _identity_after_marker(segments, "job")
    if provider_family == "smartrecruiters" and len(segments) >= 2:
        return tuple(segments[:2])
    if provider_family == "bamboohr":
        return _identity_after_marker(segments, "careers")[:1]
    if provider_family == "breezy" and segments[:1] == ["p"] and len(segments) >= 2:
        return (segments[1],)
    return ()


def _structured_job_state(
    postings: tuple[dict[str, Any], ...], *, checked_url: str, checked_at: str
) -> str:
    target = _canonical_url_identity(checked_url)
    checked_dt = parse_datetime(checked_at)
    for posting in postings:
        identities = {
            _canonical_url_identity(str(posting.get(field) or "")) for field in ("url", "@id")
        }
        identities.discard("")
        if not target or target not in identities:
            continue
        valid_through = parse_datetime(posting.get("validThrough"))
        if valid_through and checked_dt:
            return "active" if valid_through >= checked_dt else "expired"
    return "unverified"


def classify_direct_response(
    response: DirectResponse, *, original_url: str, checked_at: str = ""
) -> dict[str, Any]:
    """Classify a response without retaining its body."""

    checked = checked_at or now_iso()
    status = int(response.status or 0)
    destination = response.final_url or original_url
    signals = _page_signals(response.text)
    text = signals.visible_text
    source = urlparse(destination).hostname or "direct_link"
    if status in _TRANSIENT_CODES or status >= 500:
        return _evidence(
            kind="direct_unverified",
            confidence="unknown",
            source=source,
            checked_at=checked,
            http_status=status,
            failed_host=source,
        )
    if status in {404, 410}:
        return _evidence(
            kind="direct_closed",
            confidence="definitive",
            source=source,
            checked_at=checked,
            http_status=status,
        )
    if destination != original_url and not _redirect_preserves_posting_identity(
        original_url, destination
    ):
        original_family = _provider_detail_family(original_url)
        destination_family = _provider_detail_family(destination)
        is_ambiguous_redirect = bool(original_family and destination_family) or (
            _is_generic_career_destination(destination) or _is_auth_destination(destination)
        )
        return _evidence(
            kind="generic_redirect" if is_ambiguous_redirect else "direct_unverified",
            confidence="ambiguous" if is_ambiguous_redirect else "unknown",
            source=source,
            checked_at=checked,
            http_status=status or None,
            failed_host="" if is_ambiguous_redirect else source,
        )
    if any(marker in text for marker in _ANTI_BOT_MARKERS):
        return _evidence(
            kind="anti_bot",
            confidence="unknown",
            source=source,
            checked_at=checked,
            http_status=status,
        )
    if 200 <= status < 400:
        provider_family = _provider_detail_family(destination)
        closed_marker = any(marker in text for marker in _CLOSED_MARKERS)
        ambiguous_closed_marker = any(marker in text for marker in _AMBIGUOUS_CLOSED_MARKERS)
        has_apply_signal = _provider_has_posting_application_action(
            provider_family,
            signals.application_actions,
            checked_url=destination,
        )
        structured_state = _structured_job_state(
            signals.job_postings,
            checked_url=destination,
            checked_at=checked,
        )
        if closed_marker or ambiguous_closed_marker:
            return _evidence(
                kind="direct_closed",
                confidence="ambiguous",
                source=source,
                checked_at=checked,
                http_status=status,
            )
        if _is_generic_career_destination(destination) or _is_auth_destination(destination):
            return _evidence(
                kind="generic_redirect",
                confidence="ambiguous",
                source=source,
                checked_at=checked,
                http_status=status,
            )
        if provider_family and (has_apply_signal or structured_state == "active"):
            return _evidence(
                kind="direct_live",
                confidence="definitive",
                source=source,
                checked_at=checked,
                http_status=status,
            )
        if provider_family and structured_state == "expired":
            return _evidence(
                kind="direct_closed",
                confidence="ambiguous",
                source=source,
                checked_at=checked,
                http_status=status,
            )
        return _evidence(
            kind="direct_unverified",
            confidence="unknown",
            source=source,
            checked_at=checked,
            http_status=status,
            failed_host=source,
        )
    return _evidence(
        kind="direct_unverified",
        confidence="unknown",
        source=source,
        checked_at=checked,
        http_status=status or None,
        failed_host=source,
    )


class DirectLinkValidator:
    """Direct validator with safe redirects and conservative domain pacing."""

    def __init__(
        self,
        *,
        timeout_s: float = 12.0,
        min_domain_interval_s: float = 1.0,
        max_redirects: int = 4,
        transport: Callable[[str, float, int], DirectResponse] | None = None,
        browser_fallback: Callable[[str], DirectResponse | None] | None = None,
        browser_fallback_limit: int = 1,
    ) -> None:
        self.timeout_s = max(1.0, float(timeout_s))
        self.min_domain_interval_s = max(0.0, float(min_domain_interval_s))
        self.max_redirects = max(0, min(8, int(max_redirects)))
        self._custom_transport = transport is not None
        self.transport = transport or self._fetch
        self.browser_fallback = browser_fallback
        self.browser_fallback_limit = max(0, int(browser_fallback_limit))
        self._browser_uses = 0
        self._last_domain_check: dict[str, float] = {}
        self._domain_locks: dict[str, threading.Lock] = {}
        self._lock = threading.Lock()
        self._http_lock = threading.Lock()
        self._client: httpx.Client | None = None
        self._client_created = 0
        self._client_requests = 0
        self._timing_lock = threading.Lock()
        self._timings: dict[str, float] = {
            "checks": 0.0,
            "dnsMs": 0.0,
            "dnsCalls": 0.0,
            "paceWaitMs": 0.0,
            "transportMs": 0.0,
            "parseMs": 0.0,
            "redirectHops": 0.0,
            "timeoutCount": 0.0,
            "errorCount": 0.0,
        }
        self._outcome_counts: dict[str, int] = {}
        self._failures_by_host: dict[str, dict[str, int]] = {}
        self._local = threading.local()

    def _add_timing(self, key: str, amount: float = 1.0) -> None:
        with self._timing_lock:
            self._timings[key] = float(self._timings.get(key, 0.0)) + float(amount)

    def _record_failure(self, host: str, *, is_timeout: bool) -> None:
        counter = "timeoutCount" if is_timeout else "errorCount"
        normalized_host = str(host or "").strip().casefold() or "direct_link"
        with self._timing_lock:
            self._timings[counter] = float(self._timings.get(counter, 0.0)) + 1.0
            counts = self._failures_by_host.setdefault(
                normalized_host, {"timeoutCount": 0, "errorCount": 0}
            )
            counts[counter] += 1

    def timingSnapshot(self) -> dict[str, Any]:
        """Return bounded cumulative phase timings for the last/current checks."""

        with self._timing_lock:
            timings = dict(self._timings)
            outcomes = dict(self._outcome_counts)
            failures_by_host = {
                host: dict(counts) for host, counts in self._failures_by_host.items()
            }
            client_created = self._client_created
            client_requests = self._client_requests
        checks = int(timings.get("checks") or 0)
        snapshot: dict[str, Any] = {
            key: (
                int(value)
                if key in {"checks", "dnsCalls", "redirectHops", "timeoutCount", "errorCount"}
                else round(value, 3)
            )
            for key, value in timings.items()
        }
        snapshot["outcomes"] = outcomes
        snapshot["failuresByHost"] = {
            host: {
                "timeoutCount": int(failures_by_host[host].get("timeoutCount") or 0),
                "errorCount": int(failures_by_host[host].get("errorCount") or 0),
            }
            for host in sorted(failures_by_host)
        }
        snapshot["clientCreatedCount"] = int(client_created)
        snapshot["clientRequestCount"] = int(client_requests)
        for avg_key, total_key in (
            ("avgDnsMs", "dnsMs"),
            ("avgPaceWaitMs", "paceWaitMs"),
            ("avgTransportMs", "transportMs"),
            ("avgParseMs", "parseMs"),
        ):
            snapshot[avg_key] = (
                round(float(timings.get(total_key) or 0.0) / checks, 3) if checks else 0.0
            )
        return snapshot

    def _http_client(self) -> httpx.Client:
        with self._http_lock:
            if self._client is None:
                self._client = httpx.Client(
                    follow_redirects=False,
                    timeout=self.timeout_s,
                    limits=httpx.Limits(max_connections=64, max_keepalive_connections=32),
                )
                self._client_created += 1
            return self._client

    def close(self) -> None:
        with self._http_lock:
            client = self._client
            self._client = None
        if client is not None:
            try:
                client.close()
            except Exception:
                pass

    def _validated_public_url(self, value: str) -> bool:
        started = time.perf_counter()
        is_public = _public_http_url(value)
        self._add_timing("dnsMs", (time.perf_counter() - started) * 1000.0)
        self._add_timing("dnsCalls", 1.0)
        return is_public

    def _pace(self, url: str) -> float:
        if self.min_domain_interval_s <= 0:
            return 0.0
        started = time.perf_counter()
        try:
            domain = (urlparse(url).hostname or "").casefold()
            with self._lock:
                domain_lock = self._domain_locks.get(domain)
                if domain_lock is None:
                    domain_lock = threading.Lock()
                    self._domain_locks[domain] = domain_lock
            with domain_lock:
                now = time.monotonic()
                previous = self._last_domain_check.get(domain)
                if previous is not None:
                    delay = self.min_domain_interval_s - (now - previous)
                    if delay > 0:
                        time.sleep(delay)
                self._last_domain_check[domain] = time.monotonic()
            return (time.perf_counter() - started) * 1000.0
        finally:
            self._add_timing("paceWaitMs", (time.perf_counter() - started) * 1000.0)

    def _fetch(self, url: str, timeout_s: float, max_redirects: int) -> DirectResponse:
        current = url
        client = self._http_client()
        validated = getattr(self._local, "validated_url", None)
        self._local.validated_url = None
        for redirect_count in range(max_redirects + 1):
            if redirect_count == 0 and current == validated:
                pass
            elif not self._validated_public_url(current):
                raise ValueError("unsafe_url")
            redirect_target = ""
            result: DirectResponse | None = None
            with self._timing_lock:
                self._client_requests += 1
            transport_started = time.perf_counter()
            try:
                with client.stream(
                    "GET",
                    current,
                    headers={
                        "User-Agent": "Baluffo-Availability/1.0",
                        "Accept": "text/html,*/*;q=0.8",
                    },
                    timeout=timeout_s,
                ) as response:
                    if response.status_code in _REDIRECT_CODES and response.headers.get("Location"):
                        if redirect_count >= max_redirects:
                            raise ValueError("redirect_limit")
                        redirect_target = urljoin(current, response.headers["Location"])
                    else:
                        body_bytes = bytearray()
                        for chunk in response.iter_bytes():
                            body_bytes.extend(chunk[: max(0, 500_000 - len(body_bytes))])
                            if len(body_bytes) >= 500_000:
                                break
                        result = DirectResponse(
                            int(response.status_code),
                            str(response.url),
                            bytes(body_bytes).decode("utf-8", errors="replace"),
                        )
            finally:
                self._add_timing("transportMs", (time.perf_counter() - transport_started) * 1000.0)
            if result is not None:
                return result
            self._add_timing("redirectHops", 1.0)
            current = redirect_target
        raise ValueError("redirect_limit")

    def _record_outcome(self, result: dict[str, Any]) -> None:
        kind = str(result.get("kind") or "unknown")
        with self._timing_lock:
            self._timings["checks"] += 1.0
            self._outcome_counts[kind] = self._outcome_counts.get(kind, 0) + 1

    def check(self, url: str, *, checked_at: str = "") -> dict[str, Any]:
        checked = checked_at or now_iso()
        if not self._validated_public_url(url):
            result = _evidence(
                kind="invalid_public_url",
                confidence="unknown",
                source="direct_link",
                checked_at=checked,
            )
            self._record_outcome(result)
            return result
        self._local.validated_url = url
        self._pace(url)
        try:
            if self._custom_transport:
                transport_started = time.perf_counter()
                try:
                    response = self.transport(url, self.timeout_s, self.max_redirects)
                finally:
                    self._add_timing(
                        "transportMs", (time.perf_counter() - transport_started) * 1000.0
                    )
            else:
                response = self.transport(url, self.timeout_s, self.max_redirects)
            parse_started = time.perf_counter()
            result = classify_direct_response(response, original_url=url, checked_at=checked)
            self._add_timing("parseMs", (time.perf_counter() - parse_started) * 1000.0)
        except (TimeoutError, OSError, ValueError, httpx.HTTPError) as exc:
            is_timeout = (
                isinstance(exc, (TimeoutError, httpx.TimeoutException))
                or "timeout" in type(exc).__name__.casefold()
            )
            failed_host = urlparse(url).hostname or "direct_link"
            self._record_failure(failed_host, is_timeout=is_timeout)
            result = _evidence(
                kind="direct_unverified",
                confidence="unknown",
                source=failed_host,
                checked_at=checked,
                failed_host=failed_host,
            )
        finally:
            self._local.validated_url = None
        if (
            result.get("confidence") == "ambiguous"
            and self.browser_fallback
            and self._browser_uses < self.browser_fallback_limit
        ):
            self._browser_uses += 1
            try:
                browser_response = self.browser_fallback(url)
            except (TimeoutError, OSError, ValueError):
                browser_response = None
            if browser_response:
                parse_started = time.perf_counter()
                result = classify_direct_response(
                    browser_response, original_url=url, checked_at=checked
                )
                self._add_timing("parseMs", (time.perf_counter() - parse_started) * 1000.0)
                result["source"] = f"browser:{result.get('source') or 'direct_link'}"
        self._record_outcome(result)
        return result


__all__ = ["DirectLinkValidator", "DirectResponse", "classify_direct_response"]
