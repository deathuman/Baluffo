from __future__ import annotations

from src.source_discovery.provider_patterns import build_pattern_candidates


def test_greenhouse_pattern_row_fetches_the_region_of_the_listing_board() -> None:
    rows = build_pattern_candidates(
        [{"studio": "Acme", "careersUrl": "https://job-boards.eu.greenhouse.io/acme"}]
    )

    greenhouse = [row for row in rows if row["adapter"] == "greenhouse"]
    assert [row["api_url"] for row in greenhouse] == [
        "https://boards.eu.greenhouse.io/v1/boards/acme/jobs?content=true"
    ]
