from __future__ import annotations

from src.source_discovery.provider_patterns import build_pattern_candidates


def test_feed_seed_becomes_one_exact_provider_candidate_instead_of_name_guesses() -> None:
    rows = build_pattern_candidates(
        [{"studio": "Welevel", "feedUrl": "https://welevel.jobs.personio.de/xml"}]
    )

    assert len(rows) == 1
    assert rows[0]["adapter"] == "personio"
    assert rows[0]["feed_url"] == "https://welevel.jobs.personio.de/xml"
    assert rows[0]["discoveryStage"] == "provider_pattern"
    assert "seed_provider_url" in rows[0]["evidenceTypes"]
    assert int(rows[0]["evidenceScore"]) >= 24


def test_greenhouse_pattern_row_fetches_the_region_of_the_listing_board() -> None:
    rows = build_pattern_candidates(
        [{"studio": "Acme", "careersUrl": "https://job-boards.eu.greenhouse.io/acme"}]
    )

    greenhouse = [row for row in rows if row["adapter"] == "greenhouse"]
    assert [row["api_url"] for row in greenhouse] == [
        "https://boards.eu.greenhouse.io/v1/boards/acme/jobs?content=true"
    ]
