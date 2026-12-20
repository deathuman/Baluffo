"""Regression tests for non-job groups: Wolf Haus Games and Linktree."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.jobs.adapters.static_runtime import StaticRunDeps, build_static_source_context
from src.jobs.adapters.static_runtime_support import StaticSourceRuntimeConfig
from src.jobs.common.non_job_rows import (
    classify_non_job_row,
    is_non_job_listing_page,
    is_non_job_provider_row,
    repair_non_job_row,
)
from src.jobs.job_link_company import company_from_job_link

WOLF_SOURCE = "static:listing_url:https://www.wolfhausgames.com"
LINKTREE_PODCAST_SOURCE = "static:listing_url:https://linktr.ee/survivaljobspod"
LINKTREE_CAREERS_SOURCE = "static:listing_url:https://linktr.ee/careers"


def _payload(title: str, link: str, source: str, **extra: Any) -> dict[str, Any]:
    return {"title": title, "jobLink": link, "source": source, **extra}


# --- Wolf Haus Games -------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "link"),
    [
        ("Webcams", "https://www.pcgamer.com/uk/hardware/streaming/webcams"),
        (
            "Unreal Engine 5.9 is here...",
            "https://www.pcgamer.com/uk/hardware/unreal-engine-5-9-is-here",
        ),
        (
            "Thief VR developer entered administration after making £100,000...",
            "https://www.pcgamer.com/uk/games/vr/thief-vr-developer",
        ),
        (
            "Thread",
            "https://www.polygon.com/doomsday-cult-survival-sim-join-us-rapture-apocalypse",
        ),
        (
            "Grand Theft Auto VI's lessened gratuitous debauchery is a breath of fresh air",
            "https://gamingtrend.com/editorials/grand-theft-auto-vis-lessented",
        ),
        ("Wishlist", "https://target.georiot.com/Proxy.ashx?TSId=123"),
        ("Image", "https://cdn.mos.cms.futurecdn.net/abc123.jpg"),
        ("Mod", "https://playerunknownproductions.net/"),
    ],
)
def test_wolf_haus_rejects_off_host_media_and_partner_links(title: str, link: str) -> None:
    assert (
        classify_non_job_row(_payload(title, link, WOLF_SOURCE), source=WOLF_SOURCE) == "wolf_haus"
    )
    assert is_non_job_provider_row(_payload(title, link, WOLF_SOURCE), source=WOLF_SOURCE)


def test_wolf_haus_keeps_only_its_own_job_pages() -> None:
    own = _payload(
        "Senior Gameplay Programmer",
        "https://www.wolfhausgames.com/careers/senior-gameplay-programmer",
        WOLF_SOURCE,
    )
    assert classify_non_job_row(own, source=WOLF_SOURCE) == ""
    assert not is_non_job_provider_row(own, source=WOLF_SOURCE)
    assert is_non_job_listing_page(
        "https://www.pcgamer.com/uk/hardware/streaming/webcams",
        source_host="wolfhausgames.com",
    )
    assert is_non_job_listing_page(
        "https://www.polygon.com/doomsday-cult-survival-sim-join-us-rapture-apocalypse/",
        source_host="www.wolfhausgames.com",
    )
    assert is_non_job_listing_page(
        "https://gamingtrend.com/news/wolf-haus-games-reveals-co-op-dark-comedy-survival-game/",
        source_host="wolfhausgames.com",
    )
    assert not is_non_job_listing_page(
        "https://www.wolfhausgames.com",
        source_host="wolfhausgames.com",
    )


def test_wolf_haus_source_context_filters_polluted_media_pages() -> None:
    config = StaticSourceRuntimeConfig(
        static_profile="generic",
        static_detail_concurrency=1,
        static_source_time_budget_s=30,
        low_yield_detail_cap=1,
        very_low_yield_detail_cap=1,
        uncapped_deep_static=False,
        listing_only_hosts=[],
        default_path_tokens=[],
        default_query_keys=[],
    )
    source = {
        "name": "Wolf Haus Games (GameDevMap)",
        "company": "Wolf Haus Games",
        "adapter": "static",
        "listing_url": "https://www.wolfhausgames.com",
        "pages": [
            "https://www.wolfhausgames.com",
            "https://www.pcgamer.com/uk/hardware/streaming/webcams",
            "https://gamingtrend.com/news/wolf-haus-games-reveals-co-op/",
        ],
    }
    ctx = build_static_source_context(
        run_deps=StaticRunDeps(
            fetch_text=lambda _url, _timeout: "", timeout_s=5, retries=0, backoff_s=0
        ),
        runtime_config=config,
        html_fetcher=None,  # type: ignore[arg-type]
        source=source,
        selected_source_count=1,
        jobs=[],
        warnings=[],
        errors=[],
        details=[],
    )
    assert ctx.pages == ["https://www.wolfhausgames.com"]
    assert any("non-job listing page" in warning for warning in ctx.warnings)


def test_wolf_haus_seed_registry_has_no_media_article_pages() -> None:
    seed_path = Path("data/defaults/source-registry-active.seed.json")
    seed = json.loads(seed_path.read_text(encoding="utf-8"))
    entries = seed if isinstance(seed, list) else seed.get("sources") or seed.get("entries") or []
    wolf = next(
        entry for entry in entries if isinstance(entry, dict) and entry.get("id") == WOLF_SOURCE
    )
    assert wolf["pages"] == ["https://www.wolfhausgames.com"]
    assert wolf["detailPagesSample"] == []
    blob = json.dumps(wolf)
    for host in ("pcgamer.com", "polygon.com", "gamingtrend.com"):
        assert host not in blob


# --- Linktree --------------------------------------------------------------


@pytest.mark.parametrize(
    ("title", "link"),
    [
        ("Twitter Love", "https://twitter.com/survivaljobspod?lang=en"),
        (
            "Twitch panels: which ones to add, and the one link that keeps them current",
            "https://linktr.ee/blog/twitch-panels",
        ),
        (
            "The UGC creator journey: what to check at three, six and 12 months",
            "https://linktr.ee/blog/ugc-creator-journey",
        ),
        ("Survival Jobs on Podbean", "https://survivaljobspod.podbean.com/"),
        (
            "Apple Podcasts: Listen Now!",
            "https://podcasts.apple.com/us/podcast/survival-jobs-a-podcast/id1561082187",
        ),
        ("Guides", "https://linktr.ee/guides"),
        ("Creator Profile Directory", "https://linktr.ee/discover/creators"),
    ],
)
def test_linktree_podcast_and_marketing_pages_are_rejected(title: str, link: str) -> None:
    payload = _payload(title, link, LINKTREE_PODCAST_SOURCE, company="9FingerGames")
    assert classify_non_job_row(payload, source=LINKTREE_PODCAST_SOURCE) == "linktree"


def test_linktree_real_jobs_are_kept_and_repaired() -> None:
    payload = _payload(
        "about Staff Software Engineer, Earn",
        "https://linktr.ee/about/careers/staff-software-engineer-earn",
        LINKTREE_CAREERS_SOURCE,
        company="Studio Daimon Games",
    )
    assert classify_non_job_row(payload, source=LINKTREE_CAREERS_SOURCE) == ""
    repaired = repair_non_job_row(payload)
    assert repaired["title"] == "Staff Software Engineer, Earn"
    assert repaired["company"] == "Linktree"
    assert company_from_job_link(payload["jobLink"]) == "Linktree"
    assert (
        company_from_job_link("https://linktr.ee/about/careers/principal-product-designer")
        == "Linktree"
    )

    with_s_prefix = _payload(
        "about UX/UI Designer (Web), 6-Month Contract",
        "https://linktr.ee/s/about/careers/ux-ui-designer-web-6-month-contract",
        "static:listing_url:https://linktr.ee/s/about/careers",
        company="Studio Daimon Games",
    )
    assert classify_non_job_row(with_s_prefix) == ""
    assert repair_non_job_row(with_s_prefix)["company"] == "Linktree"
    assert repair_non_job_row(with_s_prefix)["title"] == "UX/UI Designer (Web), 6-Month Contract"


def test_linktree_rejects_non_job_links_on_a_linktree_page() -> None:
    for link in (
        "https://linktr.ee/careers",
        "https://linktr.ee/s/about/careers",
        "https://linktr.ee/survivaljobspod",
        "https://linktr.ee/blog/twitch-panels",
    ):
        payload = _payload("Careers at Linktree", link, LINKTREE_CAREERS_SOURCE)
        assert classify_non_job_row(payload, source=LINKTREE_CAREERS_SOURCE) == "linktree", link
