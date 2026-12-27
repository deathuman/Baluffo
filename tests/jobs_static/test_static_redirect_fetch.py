import pytest

from src.jobs.adapters.static_runtime_support import StaticHtmlFetcher
from src.jobs.common.http import HttpStatusError
from src.jobs.text_utils import normalize_url


def test_static_html_fetcher_follows_one_safe_same_host_redirect() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "http://example.com/careers":
            raise HttpStatusError(301, url, location="https://example.com/jobs")
        if url == "https://example.com/jobs":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("http://example.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == ["http://example.com/careers", "https://example.com/jobs"]


def test_static_html_fetcher_follows_www_alias_redirect() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://www.example.com/careers":
            raise HttpStatusError(301, url, location="https://example.com/jobs")
        if url == "https://example.com/jobs":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("https://www.example.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == ["https://www.example.com/careers", "https://example.com/jobs"]


def test_static_html_fetcher_allows_http_to_https_same_site_upgrade() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "http://www.example.com/careers":
            raise HttpStatusError(301, url, location="https://example.com/careers")
        if url == "https://example.com/careers":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("http://www.example.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == ["http://www.example.com/careers", "https://example.com/careers"]


@pytest.mark.parametrize(
    ("source", "location"),
    [
        ("https://portal.pixelfederation.com/en/career", "https://career.pixelfederation.com"),
        ("https://arte.tv/jobs", "https://jobs.arte.tv/Jobs"),
        (
            "https://jobs.upjers.com/career/jobs",
            "https://company.upjers.com/karriere/jobscareer/jobs",
        ),
        ("https://jobs.example.co.uk/careers", "https://careers.example.co.uk/jobs"),
    ],
)
def test_static_html_fetcher_follows_same_registrable_subdomain_redirect(
    source: str, location: str
) -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == source:
            raise HttpStatusError(302, url, location=location)
        if url == location:
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached(source)

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == [source, location]


def test_static_html_fetcher_follows_same_registrable_https_downgrade() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://portal.example.com/careers":
            raise HttpStatusError(302, url, location="http://career.example.com/jobs")
        if url == "http://career.example.com/jobs":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("https://portal.example.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == ["https://portal.example.com/careers", "http://career.example.com/jobs"]


def test_static_html_fetcher_rejects_cross_site_https_downgrade() -> None:
    def fetch_text(url: str, _: int) -> str:
        raise HttpStatusError(302, url, location="http://jobs.example.net/careers")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Unsafe static redirect"):
        fetcher.fetch_html_cached("https://example.com/careers")


def test_static_html_fetcher_rejects_different_registrable_domain_with_shared_suffix() -> None:
    def fetch_text(url: str, _: int) -> str:
        raise HttpStatusError(302, url, location="https://careers.other.co.uk/jobs")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Unsafe static redirect"):
        fetcher.fetch_html_cached("https://jobs.example.co.uk/careers")


def test_static_html_fetcher_rejects_unsafe_cross_host_redirect() -> None:
    def fetch_text(url: str, _: int) -> str:
        raise HttpStatusError(302, url, location="https://jobs.example.net/careers")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Unsafe static redirect"):
        fetcher.fetch_html_cached("https://example.com/careers")


def test_static_html_fetcher_follows_https_downgrade_on_www_alias() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://www.example.com/careers":
            raise HttpStatusError(302, url, location="http://example.com/careers")
        if url == "http://example.com/careers":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("https://www.example.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == ["https://www.example.com/careers", "http://example.com/careers"]


@pytest.mark.parametrize(
    ("location", "message"),
    [
        ("", "missing Location"),
        ("https://example.com/careers", "redirect loop"),
    ],
)
def test_static_html_fetcher_rejects_missing_location_and_redirect_loop(
    location: str, message: str
) -> None:
    def fetch_text(url: str, _: int) -> str:
        raise HttpStatusError(301, url, location=location)

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match=message):
        fetcher.fetch_html_cached("https://example.com/careers")


def test_static_html_fetcher_follows_two_hop_www_port_trailing_slash_chain() -> None:
    """Funovus-class chain: apex -> www with explicit :443 port -> canonical trailing slash."""
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://funovus.com/careers":
            raise HttpStatusError(301, url, location="https://www.funovus.com:443/careers")
        if url == "https://www.funovus.com:443/careers":
            raise HttpStatusError(301, url, location="/careers/")
        if url == "https://www.funovus.com:443/careers/":
            return "<html>jobs</html>"
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    html, cache_hit = fetcher.fetch_html_cached("https://funovus.com/careers")

    assert html == "<html>jobs</html>"
    assert cache_hit is False
    assert calls == [
        "https://funovus.com/careers",
        "https://www.funovus.com:443/careers",
        "https://www.funovus.com:443/careers/",
    ]
    # every visited hop is cached so later sources sharing the chain skip the network
    for visited in calls:
        assert fetcher._fetch_cache[normalize_url(visited)] == "<html>jobs</html>"


def test_static_html_fetcher_raises_after_exhausting_redirect_hops() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        raise HttpStatusError(301, url, location=f"{url}-hop")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Static redirect chain exceeded"):
        fetcher.fetch_html_cached("https://example.com/careers")
    assert len(calls) == 4  # bounded: initial fetch + 3 redirect hops


def test_static_html_fetcher_detects_cross_hop_loop() -> None:
    def fetch_text(url: str, _: int) -> str:
        target = "https://example.com/jobs" if "careers" in url else "https://example.com/careers"
        raise HttpStatusError(302, url, location=target)

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Static redirect loop"):
        fetcher.fetch_html_cached("https://example.com/careers")


def test_static_html_fetcher_rejects_downgrade_then_cross_site_hop() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://example.com/careers":
            raise HttpStatusError(302, url, location="http://www.example.com/careers")
        if url == "http://www.example.com/careers":
            raise HttpStatusError(302, url, location="https://jobs.example.net/example")
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Unsafe static redirect"):
        fetcher.fetch_html_cached("https://example.com/careers")
    assert calls == ["https://example.com/careers", "http://www.example.com/careers"]


def test_static_html_fetcher_rejects_downgrade_then_loop_back_to_https() -> None:
    calls: list[str] = []

    def fetch_text(url: str, _: int) -> str:
        calls.append(url)
        if url == "https://example.com/careers":
            raise HttpStatusError(302, url, location="http://example.com/careers")
        if url == "http://example.com/careers":
            raise HttpStatusError(302, url, location="https://example.com/careers")
        raise AssertionError(f"unexpected url: {url}")

    fetcher = StaticHtmlFetcher(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0)

    with pytest.raises(RuntimeError, match="Static redirect loop"):
        fetcher.fetch_html_cached("https://example.com/careers")
    assert calls == ["https://example.com/careers", "http://example.com/careers"]
