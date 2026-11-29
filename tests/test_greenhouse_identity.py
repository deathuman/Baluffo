from __future__ import annotations

from typing import Any

import pytest

from src.jobs.common.greenhouse_identity import greenhouse_row_api_url

_US_API = "https://boards-api.greenhouse.io/v1/boards/acme/jobs?content=true"
_EU_API = "https://boards-api.eu.greenhouse.io/v1/boards/acme/jobs?content=true"


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        # The registry fact, even when a pre-fix row still carries the US endpoint.
        ({"host": "job-boards.eu.greenhouse.io", "api_url": _US_API}, _EU_API),
        (
            {
                "host": "job-boards.greenhouse.io",
                "careersUrl": "https://job-boards.eu.greenhouse.io/acme",
            },
            _EU_API,
        ),
        # An EU API URL alone is evidence too; discovery rows can carry just that.
        ({"api_url": _EU_API}, _EU_API),
        ({"board_url": "https://boards.eu.greenhouse.io/acme"}, _EU_API),
        ({}, _US_API),
    ],
)
def test_row_endpoint_follows_the_region_the_row_declares(
    row: dict[str, Any], expected: str
) -> None:
    assert greenhouse_row_api_url("acme", row) == expected
