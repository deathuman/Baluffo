from typing import Any

import pytest

from src.jobs.availability_validator import DirectResponse, classify_direct_response
from src.jobs.state_lifecycle_transitions import apply_direct_availability_evidence

URL = "https://boards.greenhouse.io/studio/jobs/123"


def _classify(
    status: int, text: str = "", final_url: str = URL, at: str = "2026-07-01T10:00:00+00:00"
):
    return classify_direct_response(
        DirectResponse(status=status, final_url=final_url, text=text),
        original_url=URL,
        checked_at=at,
    )


def test_definitive_http_closure_and_live_details() -> None:
    assert _classify(410)["confidence"] == "definitive"
    assert _classify(410)["kind"] == "direct_closed"
    assert (
        _classify(
            200,
            "<main>Senior Tools Engineer "
            "<a aria-label='Apply now' href='/studio/jobs/123#application'>Apply</a></main>",
        )["kind"]
        == "direct_live"
    )


def test_closure_phrase_in_script_does_not_close_live_provider_job() -> None:
    evidence = _classify(
        200,
        "<script>const copy = 'this position is no longer available'</script>"
        "<main>Senior Tools Engineer "
        "<a aria-label='Apply now' href='/studio/jobs/123#application'>Apply</a></main>",
    )
    assert evidence["kind"] == "direct_live"
    assert evidence["confidence"] == "definitive"


def test_conflicting_visible_provider_signals_are_not_definitive() -> None:
    evidence = _classify(
        200,
        "<main>This position is no longer available. "
        "<a aria-label='Apply now' href='/studio/jobs/123#application'>Apply now</a></main>",
    )
    assert evidence["kind"] == "direct_closed"
    assert evidence["confidence"] == "ambiguous"


def test_unrelated_visible_closure_phrase_is_only_ambiguous() -> None:
    evidence = _classify(
        200,
        "<main>Senior Tools Engineer details</main>"
        "<aside>Recommended role: this position is no longer available</aside>",
    )
    assert evidence["kind"] == "direct_closed"
    assert evidence["confidence"] == "ambiguous"


def test_unknown_success_page_is_not_definitively_live() -> None:
    evidence = _classify(
        200,
        "<main>Senior Tools Engineer - Apply now</main>",
        "https://company.example/careers/search/123",
    )
    assert evidence["kind"] == "direct_unverified"
    assert evidence["confidence"] == "unknown"


def test_transient_and_blocked_responses_never_imply_closure() -> None:
    for status in (403, 429, 500, 503):
        evidence = _classify(status)
        assert evidence["kind"] == "direct_unverified"
        assert evidence["confidence"] == "unknown"
    assert _classify(200, "Verify you are human - Cloudflare Ray ID")["kind"] == "anti_bot"


def test_generic_cross_domain_career_redirect_is_ambiguous() -> None:
    evidence = _classify(200, "Careers", "https://company.example/careers")
    assert evidence["kind"] == "generic_redirect"
    assert evidence["confidence"] == "ambiguous"


def test_redirect_to_different_provider_posting_is_ambiguous() -> None:
    evidence = _classify(
        200,
        "<main>Senior Tools Engineer "
        "<a aria-label='Apply now' href='/studio/jobs/999/application'>Apply</a></main>",
        "https://boards.greenhouse.io/studio/jobs/999",
    )
    assert evidence["kind"] == "generic_redirect"
    assert evidence["confidence"] == "ambiguous"


def test_redirect_preserving_exact_provider_posting_can_prove_live() -> None:
    evidence = _classify(
        200,
        "<main>Senior Tools Engineer "
        "<a aria-label='Apply now' href='/studio/jobs/123/application'>Apply</a></main>",
        "https://job-boards.greenhouse.io/studio/jobs/123",
    )
    assert evidence["kind"] == "direct_live"
    assert evidence["confidence"] == "definitive"


def test_domain_pacing_sleep_does_not_block_other_domains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    validator = DirectLinkValidator(min_domain_interval_s=1.0)
    validator._last_domain_check["slow.example"] = validator_module.time.monotonic()
    entered_sleep = threading.Event()
    release_sleep = threading.Event()

    def controlled_sleep(_delay: float) -> None:
        entered_sleep.set()
        release_sleep.wait(1.0)

    monkeypatch.setattr(validator_module.time, "sleep", controlled_sleep)
    first = threading.Thread(target=lambda: validator._pace("https://slow.example/jobs/1"))
    first.start()
    assert entered_sleep.wait(1.0)
    other_done = threading.Event()

    def pace_other() -> None:
        validator._pace("https://other.example/jobs/1")
        other_done.set()

    second = threading.Thread(target=pace_other)
    second.start()
    try:
        assert other_done.wait(0.5)
    finally:
        release_sleep.set()
        first.join(1.0)
        second.join(1.0)


def test_domain_pacing_measures_interval_after_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    validator = DirectLinkValidator(min_domain_interval_s=1.0)
    clock = [100.0]
    sleeps: list[float] = []

    def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        clock[0] += delay

    monkeypatch.setattr(validator_module.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(validator_module.time, "sleep", fake_sleep)
    validator._last_domain_check["same.example"] = 100.0

    validator._pace("https://same.example/jobs/1")
    validator._pace("https://same.example/jobs/2")

    assert sleeps == [pytest.approx(1.0), pytest.approx(1.0)]
    assert validator._last_domain_check["same.example"] == pytest.approx(102.0)


def test_final_404_or_410_after_redirect_stays_definitive_closure() -> None:
    original = "https://studio.example/careers/roles/123"
    for status in (404, 410):
        evidence = classify_direct_response(
            DirectResponse(status=status, final_url="https://studio.example/careers"),
            original_url=original,
            checked_at="2026-07-01T10:00:00+00:00",
        )
        assert evidence["kind"] == "direct_closed"
        assert evidence["confidence"] == "definitive"
        assert evidence["httpStatus"] == status


def test_redirect_to_different_provider_tenant_is_ambiguous() -> None:
    original = "https://studio-a.myworkdayjobs.com/en-US/careers/job/London/Engineer_R123"
    final = "https://studio-b.myworkdayjobs.com/en-US/careers/job/London/Engineer_R123"
    evidence = classify_direct_response(
        DirectResponse(
            status=200,
            final_url=final,
            text=(
                "<main>Engineer<form aria-label='Apply now' "
                "action='/en-US/careers/job/London/Engineer_R123/application'></form></main>"
            ),
        ),
        original_url=original,
        checked_at="2026-07-01T10:00:00+00:00",
    )
    assert evidence["kind"] == "generic_redirect"
    assert evidence["confidence"] == "ambiguous"


def test_generic_same_domain_career_redirect_is_ambiguous() -> None:
    evidence = _classify(200, "Careers", "https://jobs.example.com/careers")
    assert evidence["kind"] == "generic_redirect"
    assert evidence["confidence"] == "ambiguous"


def test_direct_generic_career_page_is_not_definitively_live() -> None:
    url = "https://jobs.example.com/jobs"
    evidence = classify_direct_response(
        DirectResponse(status=200, final_url=url, text="Browse open roles"),
        original_url=url,
        checked_at="2026-07-01T10:00:00+00:00",
    )
    assert evidence["kind"] == "generic_redirect"
    assert evidence["confidence"] == "ambiguous"


def test_provider_detail_path_remains_definitively_live() -> None:
    evidence = _classify(
        200,
        "<main>Senior Tools Engineer "
        "<form aria-label='Apply now' action='/studio/jobs/123/application'></form></main>",
    )
    assert evidence["kind"] == "direct_live"
    assert evidence["confidence"] == "definitive"


def test_unrelated_provider_apply_action_does_not_prove_checked_posting_live() -> None:
    evidence = _classify(
        200,
        "<header><a aria-label='Apply now' href='/studio/jobs/999/application'>"
        "Apply to a recommended role</a></header><main>Browse similar roles</main>",
    )
    assert evidence["kind"] == "direct_unverified"
    assert evidence["confidence"] == "unknown"


def test_provider_action_posting_id_requires_exact_match() -> None:
    evidence = _classify(
        200,
        "<main><a aria-label='Apply now' href='/studio/jobs/9123/application'>"
        "Apply to a recommended role</a></main>",
    )
    assert evidence["kind"] == "direct_unverified"
    assert evidence["confidence"] == "unknown"


def test_visible_apply_phrase_without_posting_action_is_not_definitive() -> None:
    evidence = _classify(200, "<main>Senior Tools Engineer - Apply now</main>")
    assert evidence["kind"] == "direct_unverified"
    assert evidence["confidence"] == "unknown"


def test_jobposting_token_or_unrelated_schema_does_not_prove_live() -> None:
    token_only = _classify(
        200,
        '<script type="application/ld+json">{"note":"JobPosting"}</script>'
        "<main>Senior Tools Engineer</main>",
    )
    unrelated = _classify(
        200,
        '<script type="application/ld+json">'
        '{"@type":"JobPosting","url":"https://boards.greenhouse.io/studio/jobs/999",'
        '"validThrough":"2026-08-01T00:00:00+00:00"}'
        "</script><main>Senior Tools Engineer</main>",
    )
    assert token_only["kind"] == "direct_unverified"
    assert unrelated["kind"] == "direct_unverified"


def test_matching_non_expired_jobposting_is_definitively_live() -> None:
    evidence = _classify(
        200,
        '<script type="application/ld+json">'
        '{"@type":"JobPosting","url":"https://boards.greenhouse.io/studio/jobs/123",'
        '"validThrough":"2026-08-01T00:00:00+00:00"}'
        "</script><main>Senior Tools Engineer</main>",
    )
    assert evidence["kind"] == "direct_live"
    assert evidence["confidence"] == "definitive"


def test_matching_expired_jobposting_is_only_ambiguous_closure() -> None:
    evidence = _classify(
        200,
        '<script type="application/ld+json">'
        '{"@type":"JobPosting","@id":"https://boards.greenhouse.io/studio/jobs/123",'
        '"validThrough":"2026-06-01T00:00:00+00:00"}'
        "</script><main>Senior Tools Engineer</main>",
    )
    assert evidence["kind"] == "direct_closed"
    assert evidence["confidence"] == "ambiguous"


def test_ambiguous_closure_requires_matching_checks_24_hours_apart() -> None:
    entry = {
        "availabilityId": "availability_123",
        "availabilityStatus": "available",
        "status": "active",
        "lastSeenAt": "2026-06-20T10:00:00+00:00",
    }
    first = apply_direct_availability_evidence(
        entry, _classify(200, "Job not found", at="2026-07-01T10:00:00+00:00")
    )
    assert first["availabilityStatus"] == "available"
    too_soon = apply_direct_availability_evidence(
        first, _classify(200, "Job not found", at="2026-07-02T09:59:00+00:00")
    )
    assert too_soon["availabilityStatus"] == "available"
    closed = apply_direct_availability_evidence(
        first, _classify(200, "Job not found", at="2026-07-02T10:00:00+00:00")
    )
    assert closed["availabilityStatus"] == "unavailable"
    assert closed["availabilityClosureOrigin"] == "direct"


def test_direct_evidence_wins_both_source_conflicts() -> None:
    source_live = {
        "availabilityId": "availability_123",
        "availabilityStatus": "available",
        "status": "active",
    }
    closed = apply_direct_availability_evidence(source_live, _classify(404))
    assert closed["availabilityStatus"] == "unavailable"

    source_absent = {
        **closed,
        "availabilityClosureOrigin": "source_absent",
        "availabilityEvidence": {"kind": "source_absent", "confidence": "definitive"},
    }
    reopened = apply_direct_availability_evidence(
        source_absent,
        _classify(
            200,
            "<main>Senior Tools Engineer "
            "<a aria-label='Apply now' href='/studio/jobs/123#application'>Apply</a></main>",
        ),
    )
    assert reopened["availabilityStatus"] == "available"
    assert reopened["status"] == "active"


def test_source_reappearance_does_not_clear_direct_closure() -> None:
    from src.jobs.models import CanonicalJob
    from src.jobs.state_lifecycle_orchestration import apply_job_lifecycle_state

    current = CanonicalJob.from_mapping(
        {
            "dedupKey": "job-1",
            "title": "Tools Engineer",
            "company": "Studio",
            "jobLink": URL,
            "source": "provider",
            "sourceJobId": "123",
        }
    )
    previous = {
        "status": "likely_removed",
        "availabilityId": "availability_123",
        "availabilityStatus": "unavailable",
        "availabilityClosureOrigin": "direct",
        "availabilityCheckedAt": "2026-07-01T10:00:00+00:00",
        "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
        "availabilityUnavailableAt": "2026-07-01T10:00:00+00:00",
        "availabilityEvidence": _classify(410),
        "availabilityAliases": ["job-1", "source:provider:123"],
        "jobLink": URL,
        "source": "provider",
        "sourceJobId": "123",
    }
    rows, lifecycle, _archive, _summary = apply_job_lifecycle_state(
        deduped_rows=[current],
        observed_rows=[current],
        lifecycle_rows={"job-1": previous},
        finished_at="2026-07-03T10:00:00+00:00",
        allow_mark_missing=False,
    )

    assert rows == []
    assert lifecycle["job-1"]["availabilityStatus"] == "unavailable"
    assert lifecycle["job-1"]["availabilityClosureOrigin"] == "direct"


def test_validator_reuses_client_and_times_phases_with_dns_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx

    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    dns_calls: list[tuple[str, Any]] = []
    created_clients: list[Any] = []

    def fake_getaddrinfo(host: str, port: int, *_args: Any, **_kwargs: Any):
        dns_calls.append((host, port))
        return [(None, None, None, None, ("93.184.216.34", 0))]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=(
                "<main>Senior Tools Engineer "
                "<form aria-label='Apply now' action='/studio/jobs/123/application'></form>"
                "</main>"
            ),
            request=request,
        )

    real_client = httpx.Client

    def client_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(handler)
        client = real_client(*args, **kwargs)
        created_clients.append(client)
        return client

    monkeypatch.setattr(validator_module.socket, "getaddrinfo", fake_getaddrinfo)
    monkeypatch.setattr(validator_module.httpx, "Client", client_factory)
    validator = DirectLinkValidator(min_domain_interval_s=0.0)
    try:
        first = validator.check("https://boards.greenhouse.io/studio/jobs/123")
        snapshot = validator.timingSnapshot()
        assert first["kind"] == "direct_live"
        assert snapshot["checks"] == 1
        assert snapshot["dnsCalls"] == 1
        assert snapshot["clientCreatedCount"] == 1
        assert snapshot["clientRequestCount"] == 1
        assert snapshot["redirectHops"] == 0
        assert snapshot["timeoutCount"] == 0
        assert snapshot["errorCount"] == 0
        assert snapshot["outcomes"] == {"direct_live": 1}
        assert snapshot["dnsMs"] >= 0.0
        assert snapshot["transportMs"] >= 0.0
        assert snapshot["parseMs"] >= 0.0
        second = validator.check("https://boards.greenhouse.io/studio/jobs/456")
        snapshot = validator.timingSnapshot()
        assert second["kind"] in {"direct_live", "direct_unverified", "generic_redirect"}
        assert snapshot["checks"] == 2
        assert snapshot["dnsCalls"] == 2
        assert snapshot["clientCreatedCount"] == 1
        assert snapshot["clientRequestCount"] == 2
        assert len(created_clients) == 1
        assert len(dns_calls) == 2
        assert validator._http_client() is created_clients[0]
    finally:
        validator.close()


def test_validator_redirect_resolves_once_per_hop_and_keeps_ssrf_and_cap_bounds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import httpx

    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    dns_calls: list[str] = []
    requests: list[str] = []

    def fake_getaddrinfo(host: str, _port: int, *_args: Any, **_kwargs: Any):
        dns_calls.append(host)
        address = "127.0.0.1" if host == "127.0.0.1" else "93.184.216.34"
        return [(None, None, None, None, (address, 0))]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        requests.append(url)
        if url.endswith("/redirect"):
            return httpx.Response(302, headers={"Location": "/studio/jobs/123"}, request=request)
        if url.endswith("/ssrf"):
            return httpx.Response(
                302, headers={"Location": "http://127.0.0.1/secret"}, request=request
            )
        if url.endswith("/big"):
            return httpx.Response(200, content=b"x" * 600_000, request=request)
        return httpx.Response(
            200,
            text=(
                "<main>Senior Tools Engineer "
                "<form aria-label='Apply now' action='/studio/jobs/123/application'></form>"
                "</main>"
            ),
            request=request,
        )

    real_client = httpx.Client

    def client_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(validator_module.socket, "getaddrinfo", fake_getaddrinfo)
    monkeypatch.setattr(validator_module.httpx, "Client", client_factory)
    validator = DirectLinkValidator(min_domain_interval_s=0.0)
    try:
        validator.check("https://boards.greenhouse.io/studio/jobs/123/redirect")
        snapshot = validator.timingSnapshot()
        assert len(requests) == 2
        assert len(dns_calls) == 2
        assert snapshot["dnsCalls"] == 2
        assert snapshot["redirectHops"] == 1
        assert snapshot["clientRequestCount"] == 2

        before_ssrf = len(requests)
        ssrf_result = validator.check("https://boards.greenhouse.io/studio/jobs/123/ssrf")
        assert ssrf_result["kind"] == "direct_unverified"
        assert "http://127.0.0.1/secret" not in requests
        assert len(requests) == before_ssrf + 1
        assert validator.timingSnapshot()["errorCount"] == 1

        before_invalid = len(requests)
        invalid = validator.check("http://localhost/studio/jobs/123")
        assert invalid["kind"] == "invalid_public_url"
        assert len(requests) == before_invalid

        cap_response = validator._fetch("https://boards.greenhouse.io/studio/jobs/123/big", 12.0, 4)
        assert len(cap_response.text) == 500_000
        assert cap_response.status == 200
    finally:
        validator.close()

    redirect_requests = 0

    def loop_handler(request: httpx.Request) -> httpx.Response:
        nonlocal redirect_requests
        redirect_requests += 1
        return httpx.Response(302, headers={"Location": "/next"}, request=request)

    def loop_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(loop_handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(validator_module.httpx, "Client", loop_factory)
    loop_validator = DirectLinkValidator(min_domain_interval_s=0.0, max_redirects=2)
    try:
        loop_result = loop_validator.check("https://loop.example/start")
        assert loop_result["kind"] == "direct_unverified"
        assert redirect_requests == 3
        loop_snapshot = loop_validator.timingSnapshot()
        assert loop_snapshot["redirectHops"] == 2
        assert loop_snapshot["errorCount"] == 1
        assert loop_snapshot["timeoutCount"] == 0
    finally:
        loop_validator.close()


def test_validator_timeout_count_and_host_pacing(monkeypatch: pytest.MonkeyPatch) -> None:
    import threading
    import time

    import httpx

    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    def fake_getaddrinfo(host: str, _port: int, *_args: Any, **_kwargs: Any):
        return [(None, None, None, None, ("93.184.216.34", 0))]

    monkeypatch.setattr(validator_module.socket, "getaddrinfo", fake_getaddrinfo)
    real_client = httpx.Client

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    def timeout_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(timeout_handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(validator_module.httpx, "Client", timeout_factory)
    timeout_validator = DirectLinkValidator(min_domain_interval_s=0.0)
    try:
        result = timeout_validator.check("https://slow.example/jobs/1")
        snapshot = timeout_validator.timingSnapshot()
        assert result["kind"] == "direct_unverified"
        assert result["confidence"] == "unknown"
        assert snapshot["timeoutCount"] == 1
        assert snapshot["errorCount"] == 0
        assert snapshot["clientRequestCount"] == 1
    finally:
        timeout_validator.close()

    starts: list[tuple[str, float]] = []
    starts_lock = threading.Lock()

    def pacing_handler(request: httpx.Request) -> httpx.Response:
        with starts_lock:
            starts.append((str(request.url.host), time.monotonic()))
        return httpx.Response(200, text="<p>open</p>", request=request)

    def pacing_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(pacing_handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(validator_module.httpx, "Client", pacing_factory)
    pacing_validator = DirectLinkValidator(min_domain_interval_s=0.15)
    try:
        threads = [
            threading.Thread(target=lambda: pacing_validator.check("https://same.example/jobs/1")),
            threading.Thread(target=lambda: pacing_validator.check("https://same.example/jobs/2")),
        ]
        threads[0].start()
        time.sleep(0.01)
        threads[1].start()
        for thread in threads:
            thread.join(timeout=2.0)
        same_times = sorted(moment for host, moment in starts if host == "same.example")
        assert len(same_times) == 2
        assert same_times[1] - same_times[0] >= 0.13
    finally:
        pacing_validator.close()

    barrier = threading.Barrier(2)
    parallel_results: list[dict[str, Any]] = []

    def parallel_handler(request: httpx.Request) -> httpx.Response:
        barrier.wait(timeout=1.0)
        return httpx.Response(200, text="<p>open</p>", request=request)

    def parallel_factory(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(parallel_handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(validator_module.httpx, "Client", parallel_factory)
    parallel_validator = DirectLinkValidator(min_domain_interval_s=1.0)
    try:
        parallel_threads = [
            threading.Thread(
                target=lambda: parallel_results.append(
                    parallel_validator.check("https://one.example/jobs/1")
                )
            ),
            threading.Thread(
                target=lambda: parallel_results.append(
                    parallel_validator.check("https://two.example/jobs/2")
                )
            ),
        ]
        for thread in parallel_threads:
            thread.start()
        for thread in parallel_threads:
            thread.join(timeout=2.0)
        assert len(parallel_results) == 2
        assert all(result["kind"] == "direct_unverified" for result in parallel_results)
    finally:
        parallel_validator.close()


def test_unverified_failures_keep_failed_host_and_count_per_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from src.jobs import availability_validator as validator_module
    from src.jobs.availability_validator import DirectLinkValidator

    def fake_getaddrinfo(host: str, _port: int, *_args: Any, **_kwargs: Any):
        return [(None, None, None, None, ("93.184.216.34", 0))]

    monkeypatch.setattr(validator_module.socket, "getaddrinfo", fake_getaddrinfo)

    def transport(url: str, _timeout_s: float, _max_redirects: int) -> DirectResponse:
        if url.startswith("https://slow.example/"):
            raise TimeoutError("timed out")
        if url.startswith("https://broken.example/"):
            raise OSError("connection reset")
        if url.startswith("https://busy.example/"):
            return DirectResponse(503, url)
        return DirectResponse(200, url, "<p>open</p>")

    validator = DirectLinkValidator(transport=transport, min_domain_interval_s=0.0)
    try:
        timeout_one = validator.check("https://slow.example/jobs/1")
        timeout_two = validator.check("https://slow.example/jobs/2")
        error_one = validator.check("https://broken.example/jobs/1")
        http_busy = validator.check("https://busy.example/jobs/1")
        snapshot = validator.timingSnapshot()
    finally:
        validator.close()

    for result, host in (
        (timeout_one, "slow.example"),
        (timeout_two, "slow.example"),
        (error_one, "broken.example"),
        (http_busy, "busy.example"),
    ):
        assert result["kind"] == "direct_unverified"
        assert result["confidence"] == "unknown"
        assert result["source"] == host
        assert result["failedHost"] == host
    assert http_busy["httpStatus"] == 503
    assert snapshot["timeoutCount"] == 2
    assert snapshot["errorCount"] == 1
    assert snapshot["failuresByHost"] == {
        "broken.example": {"timeoutCount": 0, "errorCount": 1},
        "slow.example": {"timeoutCount": 2, "errorCount": 0},
    }

    entry = {
        "availabilityId": "availability_hash",
        "jobLink": "https://slow.example/jobs/1",
        "source": "google_sheets",
        "availabilityStatus": "available",
        "status": "active",
        "availabilityVerifiedAt": "2026-07-01T10:00:00+00:00",
    }
    updated = apply_direct_availability_evidence(entry, timeout_two)
    evidence = updated["availabilityEvidence"]
    assert updated["availabilityStatus"] == "available"
    assert updated["consecutiveAvailabilityFailures"] == 1
    assert evidence["kind"] == "direct_unverified"
    assert evidence["confidence"] == "unknown"
    assert evidence["source"] == "google_sheets"
    assert evidence["failedHost"] == "slow.example"

    busy_updated = apply_direct_availability_evidence(entry, http_busy)
    busy_evidence = busy_updated["availabilityEvidence"]
    assert busy_evidence["source"] == "google_sheets"
    assert busy_evidence["failedHost"] == "busy.example"
