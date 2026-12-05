"""Runtime pins lane tests for the browser-unavailable refusal arm."""

from __future__ import annotations

from src.ship.packaged_smoke.runtime_pins_server import PROOF_PAGE_PATH
from tests.test_packaged_smoke_runtime_pins import _browser_unavailable, _evaluate


def test_evaluate_runtime_pins_fails_when_the_refusal_is_classified_as_a_site_failure() -> None:
    evaluated = _evaluate(
        browser_unavailable=_browser_unavailable(classification="blocked_or_challenge")
    )
    assert any("instead of browser_unavailable" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_fetched_a_page() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(fetched_count=1))
    assert any("still fetched a page" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_kept_a_job() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(kept_count=1))
    assert any("still kept a job" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_reports_an_ok_status() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(status="ok"))
    assert any("instead of error" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_downloaded_over_plain_http() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(response_count=2))
    assert any(
        "still downloaded a response over plain HTTP" in failure
        for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_refusal_recommends_the_browser() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(fallback=True))
    assert any(
        "still recommended a browser fallback" in failure for failure in evaluated["failures"]
    )


def test_evaluate_runtime_pins_fails_when_the_refusal_still_requests_the_page() -> None:
    evaluated = _evaluate(refusal_requests=[PROOF_PAGE_PATH])
    assert any("still requested its start page" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_names_no_missing_module() -> None:
    refused = _browser_unavailable(
        error="browser refused: some other crawler library is not installed"
    )
    evaluated = _evaluate(browser_unavailable=refused)
    assert any("did not name scrapy_playwright" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_reports_another_finish_reason() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(finish_reason="browser_error"))
    assert any("instead of browser_unavailable" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_was_not_a_browser_request() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(browser_requested=False))
    assert any("was not a browser request" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_reported_ok() -> None:
    evaluated = _evaluate(browser_unavailable=_browser_unavailable(ok=True))
    assert any("still reported ok" in failure for failure in evaluated["failures"])


def test_evaluate_runtime_pins_fails_when_the_refusal_child_never_reports() -> None:
    evaluated = _evaluate(browser_unavailable=None)
    assert any("returned no JSON envelope" in failure for failure in evaluated["failures"])
