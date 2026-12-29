import json
from typing import cast

from src import jobs_fetcher as jf
from tests.helpers.job_fixtures import _fixture_json


def test_run_social_x_source_forwards_heartbeat_to_rss_fallback() -> None:
    social_cfg = _fixture_json("inline/test_jobs_fetcher_parsing_215.json")
    rss = _fixture_json("inline/test_jobs_fetcher_parsing_232.json")

    def fake_fetch(url: str, _: int) -> str:
        if "nitter.net/search/rss" in url:
            return cast(str, rss)
        raise RuntimeError(f"Unhandled URL: {url}")

    heartbeat_calls: list[str] = []
    rows = jf.run_social_x_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0,
        social_config=social_cfg,
        heartbeat_callback=lambda: heartbeat_calls.append("tick"),
    )

    assert len(rows) == 1
    assert "careers.nova.dev" in rows[0]["jobLink"]
    assert heartbeat_calls == ["tick"]


def test_run_social_x_source_forwards_heartbeat_to_scraper_fallback() -> None:
    social_cfg = {
        "enabled": True,
        "minConfidence": 20,
        "rejectForHirePosts": True,
        "x": {
            "enabled": True,
            "queries": ["#gamedevjobs"],
            "maxPostsPerQuery": 5,
            "api": {
                "enabled": False,
                "endpoint": "",
                "bearerTokenEnv": "BALUFFO_X_BEARER_TOKEN",
            },
            "scraperFallback": {"enabled": True, "endpoint": "https://example.local/x-search"},
            "rssFallback": {"enabled": False, "instances": []},
        },
    }
    payload = {
        "data": [
            {
                "id": "988",
                "text": (
                    "Moonshot Games is hiring gameplay engineers. "
                    "Apply at https://moonshotgames.com"
                ),
                "created_at": "2026-03-09T11:00:00Z",
            }
        ]
    }

    def fake_fetch(url: str, _: int) -> str:
        if "example.local/x-search" in url:
            return json.dumps(payload)
        raise RuntimeError(f"Unhandled URL: {url}")

    heartbeat_calls: list[str] = []
    rows = jf.run_social_x_source(
        fetch_text=fake_fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0,
        social_config=social_cfg,
        heartbeat_callback=lambda: heartbeat_calls.append("tick"),
    )

    assert len(rows) == 1
    assert rows[0]["jobLink"] == "https://moonshotgames.com/"
    assert heartbeat_calls == ["tick"]
