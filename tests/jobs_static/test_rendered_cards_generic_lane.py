"""Tests for the generic rendered-card/off-tenant ATS lane."""

from __future__ import annotations

from ._helpers import (
    AdapterPluginContext,
    extract_rendered_card_jobs,
    rendered_cards,
)


def test_generic_rendered_lane_routes_replaced_hosts_and_keeps_site_rule_hosts_out() -> None:
    for host in (
        "naughtydog.com",
        "www.naughtydog.com",
        "jobs.zenimax.com",
        "astridentertainment.com",
        "www.astridentertainment.com",
        "globalstep.com",
        "www.globalstep.com",
        "naconstudiomilan.com",
        "www.naconstudiomilan.com",
        "outerdawn.com",
        "www.outerdawn.com",
    ):
        ctx = AdapterPluginContext(family="static", adapter_key="static", source_identity=host)
        assert rendered_cards.can_handle(ctx)
    for host in (
        "hrmos.co",
        "careers.blizzard.com",
        "www.climaxstudios.com",
        "playstack.com",
        "upsurgestudios.com",
        "larian.com",
        "littlechicken.nl",
        "supercell.com",
    ):
        ctx = AdapterPluginContext(family="static", adapter_key="static", source_identity=host)
        assert not rendered_cards.can_handle(ctx)


def test_generic_rendered_lane_astrid_cards_prefer_card_location_over_page_intro() -> None:
    html = """
        <html><body><article>
          <h1>Build meaningful experiences with us</h1>
          <p>Our team spans the US, the UK, and beyond with a fully remote approach.</p>
          <div class="job-listing">
            <h5 class="job-title"><a href="https://apply.workable.com/j/BB8CA3C8D4">Senior Gameplay Engineer</a></h5>
            <div class="job-location">United Kingdom</div>
          </div>
          <div class="job-listing">
            <h5 class="job-title"><a href="https://apply.workable.com/j/AB6A5EB788">Senior Gameplay Engineer &#8211; Characters</a></h5>
            <div class="job-location">United Kingdom, United States</div>
          </div>
        </article></body></html>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://astridentertainment.com/careers",
        company="Astrid Entertainment",
        source_id="astrid_test",
        allow_any_anchor=True,
    )
    assert [row["title"] for row in rows] == [
        "Senior Gameplay Engineer",
        "Senior Gameplay Engineer – Characters",
    ]
    assert [row["country"] for row in rows] == ["GB", "GB"]
    assert all(row["jobLink"].startswith("https://apply.workable.com/j/") for row in rows)


def test_generic_rendered_lane_globalstep_duration_is_not_a_location() -> None:
    html = """
        <a href="https://globalstep.com/jobs/qa-tester/">
          <h2>QA Tester</h2>
          <span>Pune – India</span>
          <span>8-15 Years</span>
          <span>More Details</span>
        </a>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://globalstep.com/careers/",
        company="GlobalStep",
        source_id="globalstep_test",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    assert rows[0]["title"] == "QA Tester"
    assert rows[0]["jobLink"] == "https://globalstep.com/jobs/qa-tester"
    assert rows[0]["city"] == "Pune"
    assert rows[0]["country"] == "IN"
    assert "Years" not in rows[0]["locationSummary"]


def test_generic_rendered_lane_keeps_country_only_structured_location() -> None:
    html = """
        <section class="careers">
          <a href="https://globalstep.com/jobs/qa-intern/">
            <h2>QA Intern</h2>
            <span>portugal</span>
            <span>6 Months</span>
          </a>
        </section>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://globalstep.com/careers/",
        company="GlobalStep",
        source_id="globalstep_country_only",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    assert rows[0]["city"] == ""
    assert rows[0]["country"] == "PT"


def test_generic_rendered_lane_outerdawn_heading_and_read_apply_cta() -> None:
    html = """
        <div class="careerrow">
          <div class="contentbox">
            <h3 class="contentbox__heading">Data Analyst (Mid or Senior Level)</h3>
            <div class="contentbox__subheading">Auckland, New Zealand</div>
            <a href="/careers/data-analyst" class="button">Read &amp; Apply</a>
          </div>
        </div>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.outerdawn.com/careers",
        company="Outerdawn",
        source_id="outerdawn_test",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    assert rows[0]["title"] == "Data Analyst (Mid or Senior Level)"
    assert rows[0]["jobLink"] == "https://www.outerdawn.com/careers/data-analyst"
    assert rows[0]["city"] == "Auckland"
    assert rows[0]["country"] == "NZ"


def test_generic_rendered_lane_amber_jobvite_card_location() -> None:
    html = """
        <a href="https://jobs.jobvite.com/amberstudiocareers/job/oSIbufwZ">
          <div class="jv-job-list-name">Senior Unity Game Engineer</div>
          <div class="jv-job-list-location">Remote, Brazil</div>
        </a>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://jobs.jobvite.com/amberstudiocareers/search?l=Worldwide",
        company="Amber",
        source_id="amber_test",
        allow_any_anchor=True,
    )
    assert len(rows) == 1
    assert rows[0]["title"] == "Senior Unity Game Engineer"
    assert rows[0]["country"] == "BR"


def test_generic_rendered_lane_ignores_script_style_and_cta_nav_rows() -> None:
    html = """
        <html><body>
          <script>var card = '<a href="/jobs/fake">Fake Engineer</a><span>Berlin, DE</span>';</script>
          <style>.job::after { content: '<a href="/jobs/css">CSS Artist</a>'; }</style>
          <noscript><a href="/jobs/noscript">Noscript Designer</a></noscript>
          <a href="/careers/">Careers Home</a>
          <a href="/benefits">Benefits &amp; Perks</a>
          <a href="/culture">Culture &amp; Values</a>
          <a href="/careers/read-apply">Read &amp; Apply</a>
          <div><a href="/jobs/real">Gameplay Engineer</a><span>Berlin, DE</span></div>
        </body></html>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://example.com/careers",
        company="Example Studio",
        source_id="generic_lane_noise",
        allow_any_anchor=True,
    )
    assert [(row["title"], row["jobLink"]) for row in rows] == [
        ("Gameplay Engineer", "https://example.com/jobs/real")
    ]


def test_generic_rendered_lane_keeps_ats_job_invite_links_alongside_explicit_links() -> None:
    html = """
        <div class="card">
          <h3>Scrum Master</h3>
          <a href="https://www.miniclip.com/careers/vacancies/scrum-master/1836">Scrum Master</a>
          <a href="https://careers.miniclip.com/job-invite/1836">Scrum Master</a>
        </div>
        """
    rows = extract_rendered_card_jobs(
        html,
        page_url="https://www.miniclip.com/careers/vacancies",
        company="Miniclip",
        source_id="miniclip_lane",
        allow_any_anchor=True,
    )
    assert {row["jobLink"] for row in rows} == {
        "https://www.miniclip.com/careers/vacancies/scrum-master/1836",
        "https://careers.miniclip.com/job-invite/1836",
    }
