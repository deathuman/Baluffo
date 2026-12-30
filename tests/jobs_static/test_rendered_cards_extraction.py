"""Tests for rendered cards and static plugins extraction behavior."""

import time

import pytest

from src.jobs.adapters.plugins.static import _rendered_cards as rendered_cards_module
from tests.helpers.inline_jobs_builders import (
    make_jobs_static_test_rendered_cards_extraction_213,
)
from tests.helpers.job_fixtures import _fixture_json

# ruff: noqa: F401
from ._helpers import (
    FIXTURES_DIR,
    AdapterPluginContext,
    Counter,
    GenericCareersSpider,
    HtmlResponse,
    Path,
    Request,
    _fixture,
    _looks_like_location_cell,
    _parse_structured_locations,
    _read_fixture,
    ats_wrappers,
    build_city_garbage_report,
    build_contamination_report,
    build_location_quality_report,
    build_public_text_quality_report,
    classify_job_page,
    default_registry,
    ensure_provider_plugins,
    extract_rendered_card_jobs,
    frontier,
    hashlib,
    jf,
    jfr,
    jobs_canonicalize,
    jobs_common_config,
    jobs_common_registry,
    jobs_dedup,
    jobs_registry,
    jobs_reporting,
    kojima,
    process_detail_link,
    rendered_cards,
    scrapy_runner,
    sheet_studios,
    source_detail_limit_for,
    source_detail_retries_for,
    static_helpers,
    static_scrapy,
    workspace_tmpdir,
)


def test_add_detail_link_rejects_linkedin_job_urls_before_detail_fetch() -> None:
    detail_links: list[tuple[str, str]] = []
    detail_seen: set[str] = set()
    seen_links: set[str] = set()
    link_rejections: Counter[str] = Counter()

    static_helpers.add_detail_link(
        detail_links,
        detail_seen,
        seen_links,
        link_rejections,
        candidate_url="https://www.linkedin.com/jobs/view/1234567890/",
        anchor_text="Senior Engineer",
        enforce_heuristics=False,
        page_url="https://www.example.com/careers",
        source={"company": "Example"},
        default_path_tokens=[],
        default_query_keys=[],
    )

    assert detail_links == []
    assert link_rejections["dead_listing_page"] == 1


def test_add_detail_link_rejects_regular_navigation_titles_before_detail_fetch() -> None:
    detail_links: list[tuple[str, str]] = []
    detail_seen: set[str] = set()
    seen_links: set[str] = set()
    link_rejections: Counter[str] = Counter()

    static_helpers.add_detail_link(
        detail_links,
        detail_seen,
        seen_links,
        link_rejections,
        candidate_url="https://example.com/jobs/about",
        anchor_text="About",
        enforce_heuristics=True,
        page_url="https://example.com/careers",
        source={"company": "Example"},
        default_path_tokens=["/job/", "/jobs/"],
        default_query_keys=["job_id"],
    )

    assert detail_links == []
    assert link_rejections["dead_listing_page"] == 1


def test_add_detail_link_strips_unknown_worlds_trailing_backslash() -> None:
    detail_links: list[tuple[str, str]] = []
    detail_seen: set[str] = set()
    seen_links: set[str] = set()
    link_rejections: Counter[str] = Counter()

    static_helpers.add_detail_link(
        detail_links,
        detail_seen,
        seen_links,
        link_rejections,
        candidate_url="https://boards.greenhouse.io/unknownworlds/jobs/7535230002\\",
        anchor_text="Lead Environment Artist",
        enforce_heuristics=False,
        page_url="https://unknownworlds.com/en/careers",
        source={"company": "Unknown Worlds Entertainment"},
        default_path_tokens=[],
        default_query_keys=[],
    )

    assert detail_links == [
        ("https://boards.greenhouse.io/unknownworlds/jobs/7535230002", "Lead Environment Artist")
    ]
    assert not link_rejections


def test_classify_job_page_rejects_tether_style_regular_pages_as_dead_listing_pages() -> None:
    for url in (
        "https://www.tetherstudios.com/about",
        "https://www.tetherstudios.com/support",
        "https://www.tetherstudios.com/privacy",
        "https://www.tetherstudios.com/all-games",
        "https://www.tetherstudios.com/games/yatzy-royale",
    ):
        job_like, reason = classify_job_page("", url)
        assert not job_like
        assert reason == "dead_listing_page"


def test_extract_rendered_card_jobs_handles_table_row_manual_website_cards() -> None:
    html = """
        <html>
          <body>
            <table class="jobs-table">
              <tbody>
                <tr class="job-row">
                  <td><a href="/jobs/environment-artist">Environment Artist</a></td>
                  <td>Remote</td>
                  <td>Permanent</td>
                  <td><a href="/jobs/environment-artist">Details</a></td>
                </tr>
                <tr class="job-row">
                  <td><a href="/jobs/technical-artist">Technical Artist</a></td>
                  <td>Berlin, Germany</td>
                  <td>Contract</td>
                  <td><a href="/jobs/technical-artist">View Details</a></td>
                </tr>
              </tbody>
            </table>
          </body>
        </html>
        """

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers",
        company="Example Studio",
        source_id="example_manual_table",
        allow_any_anchor=True,
    )
    assert len(rows) == 2
    assert {row["title"] for row in rows} == {"Environment Artist", "Technical Artist"}
    assert {row["jobLink"] for row in rows} == {
        "https://example.com/jobs/environment-artist",
        "https://example.com/jobs/technical-artist",
    }
    assert {row["city"] for row in rows} == {"", "Berlin"}
    assert {row["country"] for row in rows} == {"", "DE"}


def test_extract_rendered_card_jobs_keeps_tether_category_openings() -> None:
    html = _fixture_json("inline/jobs_static/test_rendered_cards_extraction_183.json")

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.tetherstudios.com/careers",
        company="Tether Studios",
        source_id="tether_category_openings",
        allow_any_anchor=True,
    )
    assert len(rows) == 2
    assert {row["title"] for row in rows} == {"Tech", "Art"}
    assert {row["jobLink"] for row in rows} == make_jobs_static_test_rendered_cards_extraction_213()


def test_extract_rendered_card_jobs_parses_stellar_structured_anchor_cells() -> None:
    html = """
        <a href="https://jobs.ashbyhq.com/stellarentertainment/4526ffd2-860e-4e2d-8743-4e637ca0ced6" target="_blank" class="join_row Art United Kingdom">
          <div class="d-table-cell vacancy ps-1 pe-3 pe-md-0">Technical Artist</div>
          <div class="d-table-cell vacancy">Art</div>
          <div class="d-table-cell vacancy text-end pe-1">Guildford, UK | Utrecht, NL</div>
          <div class="d-table-cell d-none">United Kingdom</div>
        </a>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://stellarentertainment.software/join-us/",
        company="Stellar Entertainment Software",
        source_id="stellar_exact_anchor",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    row = rows[0]
    assert row["title"] == "Technical Artist"
    assert row["city"] == "Guildford"
    assert row["country"] == "GB"
    assert row["locations"] == _fixture_json(
        "inline/jobs_static/test_rendered_cards_extraction_240.json"
    )
    assert row["locationSummary"] == "Guildford, GB | Utrecht, NL"
    assert (
        row["jobLink"]
        == "https://jobs.ashbyhq.com/stellarentertainment/4526ffd2-860e-4e2d-8743-4e637ca0ced6"
    )


def test_extract_rendered_card_jobs_rejects_campaign_landing_pages() -> None:
    html = """
        <html>
          <body>
            <article class="card">
              <a href="/latin-america-student-and-recent-graduates">
                Latin America Student and Recent Graduates Explore internship and apprenticeship roles across exciting teams including consumer products, entertainment and sports in Latin America! Jan. 14, 2025
              </a>
              <div>Latin America Student and Recent Graduates</div>
            </article>
          </body>
        </html>
        """

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.disneycareers.com/en/search-jobs/game/391/1",
        company="Disney",
        source_id="disney_campaign_page",
        allow_any_anchor=True,
    )
    assert rows == []


def test_extract_rendered_card_jobs_rejects_generic_site_pages_with_allow_any_anchor() -> None:
    html = """
        <html>
          <body>
            <article class="card">
              <h3>Yatzy Royale A Classic Puzzle with No Dice</h3>
              <a href="/games/yatzy-royale">Learn More</a>
            </article>
            <article class="card">
              <h3>Tech</h3>
              <a href="/job/tech">Learn More</a>
            </article>
            <article class="card">
              <h3>Art</h3>
              <a href="/job/art">Read More</a>
            </article>
            <article class="card">
              <h3>About Tether Studios</h3>
              <a href="/about">Learn More</a>
            </article>
            <article class="card">
              <h3>Search FAQ</h3>
              <a href="/support">View Details</a>
            </article>
            <article class="card">
              <h3>Privacy Policy</h3>
              <a href="/privacy">Read More</a>
            </article>
            <article class="card">
              <h3>Games</h3>
              <a href="/all-games">Details</a>
            </article>
            <article class="job-card">
              <h3>Business Development Manager</h3>
              <div>Helsinki Metropolitan Area</div>
              <div>Permanent</div>
              <a href="/careers/business-development-manager">Apply Now</a>
            </article>
          </body>
        </html>
        """

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.tetherstudios.com/careers",
        company="Tether Studios",
        source_id="tether_mixed_pages",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    assert rows[0]["title"] == "Business Development Manager"
    assert (
        rows[0]["jobLink"] == "https://www.tetherstudios.com/careers/business-development-manager"
    )


def test_extract_rendered_cards_rejects_account_policy_and_corporate_nav_links() -> None:
    html = """
        <html><body>
          <div class="card">
            <span><a href="/careers/vacancies/scrum-master/1836" class="text-secondary hidden">Scrum Master</a>
            <a href="https://careers.miniclip.com/job-invite/1836/">Scrum Master</a></span>
            <span>Zoetermeer, Netherlands</span>
          </div>
          <div class="card">
            <span><a href="/careers/vacancies/creative-manager/1880" class="text-secondary hidden">Creative Manager</a>
            <a href="https://careers.miniclip.com/job-invite/1880/">Creative Manager</a></span>
            <span>Lisbon, Portugal</span>
          </div>
          <a href="https://me.miniclip.com">My account</a>
          <a href="/content-and-conduct-policy">Content and Conduct Policy</a>
          <a href="/en/career/our-culture">Our culture</a>
          <a href="/en/investors/analysts-and-estimates">Analysts and estimates</a>
          <a href="#marketing-user-acquisition">Marketing &amp; User Acquisition</a>
        </body></html>
        """

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.miniclip.com/careers/vacancies",
        company="Miniclip",
        source_id="miniclip_cards",
        allow_any_anchor=True,
    )

    assert {row["title"] for row in rows} == {"Scrum Master", "Creative Manager"}
    assert all(
        row["jobLink"].startswith("https://www.miniclip.com/careers/vacancies/")
        or row["jobLink"].startswith("https://careers.miniclip.com/job-invite/")
        for row in rows
    )


def test_extract_rendered_card_jobs_rejects_skip_link_and_archive_blog_cards() -> None:
    """Lanterns 2026-11-28: a visually-hidden skip link and a 2020 internship
    archive post both reached the extractor as titles. The shared parser-noise
    gate rejects them here, while real cards (including an internship) emit.
    """
    html = """
        <html>
          <body>
            <div class="second-row"><div id="menus"><nav id="main-menu">
              <a href="#main" title="Skip to content" class="visuallyhidden">Skip to content</a>
              <ul class="menu"><li><a href="/careers">Careers</a></li></ul>
            </nav></div></div>
            <div class="standard-post-format clearfix as-image">
              <div class="post-media"><div class="thumbnail">
                <a href="https://lanterns-studios.com/2020-internships-at-lanterns/" title="2020 Internships at Lanterns"><img src="/thumb.jpg"></a>
              </div></div>
              <div class="post-content"><h3><a href="https://lanterns-studios.com/2020-internships-at-lanterns/">2020 Internships at Lanterns</a></h3></div>
            </div>
            <article class="job-card">
              <h3>Level Designer</h3>
              <div>Montreal, Canada</div>
              <a href="/careers/level-designer">Apply Now</a>
            </article>
            <article class="job-card">
              <h3>Marketing Intern</h3>
              <div>Montreal, Canada</div>
              <a href="/careers/marketing-intern">Apply Now</a>
            </article>
          </body>
        </html>
        """

    rows = extract_rendered_card_jobs(
        html,
        page_url="https://lanterns-studios.com/",
        company="Lanterns Studios",
        source_id="lanterns_root",
        allow_any_anchor=True,
    )

    assert [row["title"] for row in rows] == ["Level Designer", "Marketing Intern"]


def test_extract_rendered_card_jobs_skips_non_location_cells_before_city_extraction() -> None:
    html = """
        <a href="https://example.com/jobs/1" target="_blank" class="join_row">
          <div class="d-table-cell vacancy ps-1 pe-3 pe-md-0">Gameplay Engineer</div>
          <div class="d-table-cell vacancy">.elementor</div>
          <div class="d-table-cell vacancy">AI Solutions PM</div>
          <div class="d-table-cell vacancy">Administrative & Support Services</div>
          <div class="d-table-cell vacancy">AGREE DISAGREE LEARN MORE</div>
          <div class="d-table-cell vacancy">Assist with outdoor photos</div>
          <div class="d-table-cell vacancy">Art & Animation</div>
          <div class="d-table-cell vacancy text-end pe-1">Berlin, DE</div>
        </a>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers/",
        company="Example Studio",
        source_id="example_rendered_noise",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    row = rows[0]
    assert row["title"] == "Gameplay Engineer"
    assert row["city"] == "Berlin"
    assert row["country"] == "DE"
    assert row["locations"] == [{"city": "Berlin", "country": "DE"}]
    assert row["locationSummary"] == "Berlin, DE"


def test_rendered_card_family_and_ats_wrapper_do_not_overlap_on_zenimax() -> None:
    ctx = AdapterPluginContext(
        family="static",
        adapter_key="static",
        source_identity="jobs.zenimax.com",
    )
    assert ats_wrappers.can_handle(ctx)
    assert not rendered_cards.can_handle(ctx)


def test_rendered_card_block_lines_are_derived_once_per_block(monkeypatch) -> None:
    """A block's text is derived once, not once per anchor it holds.

    The Lanterns detail page is one 6.58 MB block holding 6,065 anchors. Deriving
    that block's fragment lines (four tag-stripping regex passes) for every anchor
    is what held a live fetch run for 3,999,782 ms against a 90 s source budget.
    """
    anchors = "".join(
        f'<a href="/jobs/role-{index}">Gameplay Engineer {index}</a><span>Berlin, DE</span>'
        for index in range(25)
    )
    html = f"<html><body><div class='board'>{anchors}</div></body></html>"
    calls: list[int] = []
    real_lines = rendered_cards_module.html_fragment_lines

    def _counting_lines(fragment: str) -> list[str]:
        calls.append(len(fragment))
        return real_lines(fragment)

    monkeypatch.setattr(rendered_cards_module, "html_fragment_lines", _counting_lines)
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers",
        company="Example Studio",
        source_id="example_block_lines",
        allow_any_anchor=True,
    )

    assert len(rows) == 25
    # One derivation per block, never one per anchor.
    assert len(calls) <= 2


class _ReadCounterClock:
    """Deterministic ``time`` stand-in for deadline tests.

    ``perf_counter`` returns one fixed instant until the configured read, then a
    reading past any deadline derived from that instant, so no wall clock leaks
    into the assertion.
    """

    def __init__(self, *, expire_on_read: int, now: float = 0.0) -> None:
        self._now = now
        self._expire_on_read = expire_on_read
        self._reads = 0

    def perf_counter(self) -> float:
        self._reads += 1
        return self._now if self._reads < self._expire_on_read else self._now + 10_000.0


def test_rendered_card_parse_stops_at_the_source_deadline() -> None:
    """A pure parse has no network to interrupt it, so the clock must stop it."""
    html = (
        "<html><body><div class='board'>"
        "<a href='/jobs/gameplay-engineer'>Gameplay Engineer</a>"
        "</div></body></html>"
    )
    with pytest.raises(TimeoutError, match="time_budget_exceeded"):
        extract_rendered_card_jobs(
            html,
            page_url="https://example.com/careers",
            company="Example Studio",
            source_id="example_deadline",
            allow_any_anchor=True,
            deadline_monotonic=time.perf_counter() - 1.0,
        )


def test_rendered_card_deadline_check_runs_inside_a_block(monkeypatch) -> None:
    """The clock is read inside a block, not only between blocks.

    A page-sized block is a single iteration of the outer loop, so a check that only
    ran between blocks would leave the whole block -- the 15.6 M ms case -- unwatched.
    The clock passes the block check and expires while the block is still being
    scanned, so a parse that only checked between blocks would return instead of
    raising. Nothing here counts checks or rows; both are fixture arithmetic.
    """
    anchors = "".join(
        f"<a href='/jobs/role-{index}'>Gameplay Engineer {index}</a>" for index in range(5)
    )
    html = f"<html><body><article class='card'>{anchors}</article></body></html>"
    clock = _ReadCounterClock(expire_on_read=3)  # block check, first anchor, then expired
    monkeypatch.setattr(rendered_cards_module, "time", clock)

    with pytest.raises(TimeoutError, match="time_budget_exceeded"):
        extract_rendered_card_jobs(
            html,
            page_url="https://example.com/careers",
            company="Example Studio",
            source_id="example_per_anchor_checks",
            allow_any_anchor=True,
            block_tags=("article",),
            deadline_monotonic=1.0,
        )


def test_rendered_card_parse_aborts_partway_through_one_oversized_block(monkeypatch) -> None:
    """An expired clock must stop the parse *inside* a page-sized block.

    The 15.6 M ms row is one source that burned 94% of a 4.5-hour run, and its page
    is a single multi-megabyte block, so a check that only ran between blocks never
    fired. Here the clock passes the block check and expires on the second anchor.
    """

    anchor_count = 6
    anchors = "".join(
        f"<a href='/jobs/role-{index}'>Gameplay Engineer {index}</a><span>Berlin, DE</span>"
        for index in range(anchor_count)
    )
    filler = "<p>" + ("filler text " * 20_000) + "</p>"
    html = f"<html><body><div class='page'>{filler}{anchors}</div></body></html>"
    assert len(html) > rendered_cards_module._RENDERED_CARD_BLOCK_MAX_CHARS

    clock = _ReadCounterClock(expire_on_read=3)  # block check, first anchor, then expired
    monkeypatch.setattr(rendered_cards_module, "time", clock)
    windows: list[str] = []
    real_window = rendered_cards_module._window_around_anchor

    def _counting_window(block_html: str, start: int, end: int) -> str:
        windows.append(block_html[start:end])
        return real_window(block_html, start, end)

    monkeypatch.setattr(rendered_cards_module, "_window_around_anchor", _counting_window)

    with pytest.raises(TimeoutError, match="time_budget_exceeded"):
        extract_rendered_card_jobs(
            html,
            page_url="https://example.com/careers",
            company="Example Studio",
            source_id="example_oversized_deadline",
            allow_any_anchor=True,
            block_tags=("div",),
            deadline_monotonic=1.0,
        )

    # The block check passed, and the abort landed inside that one block.
    assert 0 < len(windows) < anchor_count


def test_process_detail_html_stops_a_pure_parse_at_the_source_deadline() -> None:
    """The detail entry point carries the source clock into the rendered parse."""
    from src.jobs.adapters.static_detail_heuristics import process_detail_html

    with pytest.raises(TimeoutError, match="time_budget_exceeded"):
        process_detail_html(
            detail="https://example.com/jobs/gameplay-engineer",
            detail_title="Gameplay Engineer",
            detail_html=(
                "<html><body><div>"
                "<a href='/jobs/gameplay-engineer'>Gameplay Engineer</a>"
                "</div></body></html>"
            ),
            fetch_ms=1,
            cache_hit=False,
            company="Example Studio",
            source_name="Example Studio",
            source={},
            ignored_link_titles=set(),
            deadline_monotonic=time.perf_counter() - 1.0,
        )


def test_oversized_block_window_keeps_nearby_title_and_location(monkeypatch) -> None:
    """The cap must not drop a card whose title/location live just outside the link.

    A card is usually ``<a>Apply</a><h3>Title</h3><span>Berlin</span>``, so reading
    the anchor body alone would lose both. The bounded window around the anchor has
    to recover them while still never reading the page-sized block.
    """
    filler = "<p>" + ("filler text " * 20_000) + "</p>"
    card = (
        "<div class='row'><a href='/jobs/gameplay-engineer'>Apply</a>"
        "<h3>Gameplay Engineer</h3><span>Berlin, Germany</span></div>"
    )
    html = f"<html><body><div class='page'>{filler}{card}</div></body></html>"
    assert len(html) > rendered_cards_module._RENDERED_CARD_BLOCK_MAX_CHARS
    sizes: list[int] = []
    real_lines = rendered_cards_module.html_fragment_lines

    def _counting_lines(fragment: str) -> list[str]:
        sizes.append(len(fragment))
        return real_lines(fragment)

    monkeypatch.setattr(rendered_cards_module, "html_fragment_lines", _counting_lines)
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers",
        company="Example Studio",
        source_id="example_window",
        allow_any_anchor=True,
    )

    assert len(rows) == 1
    assert rows[0]["title"] == "Gameplay Engineer"
    assert rows[0]["city"] == "Berlin"
    assert rows[0]["country"] == "DE"
    # Only the bounded window is ever read, never the page-sized block.
    assert max(sizes) <= 2 * rendered_cards_module._RENDERED_CARD_WINDOW_CHARS + len(card) + 64


def test_oversized_block_window_does_not_adopt_a_distant_location() -> None:
    """The window is a card's own neighbourhood, not the whole page."""
    filler = "<p>" + ("filler text " * 20_000) + "</p>"
    distant = "<span>Reykjavik, Iceland</span>"
    card = (
        "<div class='row'><a href='/jobs/technical-artist'>Apply</a>"
        "<h3>Technical Artist</h3><span>Berlin, Germany</span></div>"
    )
    html = f"<html><body><div class='page'>{distant}{filler}{card}</div></body></html>"
    assert len(html) > rendered_cards_module._RENDERED_CARD_BLOCK_MAX_CHARS
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers",
        company="Example Studio",
        source_id="example_window_decoy",
        allow_any_anchor=True,
    )

    assert len(rows) == 1
    assert rows[0]["city"] == "Berlin"
