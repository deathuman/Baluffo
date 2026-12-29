from __future__ import annotations

import pytest

from src.source_discovery import provider_inference
from src.source_registry import ensure_source_id, source_identity
from src.url_hosts import host_matches_domain_pattern, normalized_host
from tests.helpers.inline_admin_builders import (
    make_admin_test_admin_bridge_ops_registry_86,
)


@pytest.mark.parametrize(
    ("url", "adapter", "provider_key", "provider_value"),
    [
        (
            "https://boards.greenhouse.io/example-studio/jobs/123",
            "greenhouse",
            "api_url",
            "https://boards-api.greenhouse.io/v1/boards/examplestudio/jobs?content=true",
        ),
        (
            "https://job-boards.greenhouse.io/example-studio/jobs/123",
            "greenhouse",
            "api_url",
            "https://boards-api.greenhouse.io/v1/boards/examplestudio/jobs?content=true",
        ),
        (
            "https://job-boards.eu.greenhouse.io/example-studio",
            "greenhouse",
            "api_url",
            "https://boards.eu.greenhouse.io/v1/boards/examplestudio/jobs?content=true",
        ),
        (
            "https://boards.eu.greenhouse.io/example-studio/jobs/9",
            "greenhouse",
            "api_url",
            "https://boards.eu.greenhouse.io/v1/boards/examplestudio/jobs?content=true",
        ),
        (
            "https://boards.eu.greenhouse.io/v1/boards/example-studio/jobs?content=true",
            "greenhouse",
            "api_url",
            "https://boards.eu.greenhouse.io/v1/boards/examplestudio/jobs?content=true",
        ),
        (
            "https://api.lever.co/v0/postings/example-studio?mode=json",
            "lever",
            "api_url",
            "https://api.lever.co/v0/postings/examplestudio?mode=json",
        ),
        (
            "https://jobs.eu.lever.co/quanticdream",
            "lever",
            "api_url",
            "https://api.eu.lever.co/v0/postings/quanticdream?mode=json",
        ),
        (
            "https://api.smartrecruiters.com/v1/companies/ExampleStudio/postings",
            "smartrecruiters",
            "company_id",
            "ExampleStudio",
        ),
        (
            "https://apply.workable.com/example-studio/",
            "workable",
            "api_url",
            "https://apply.workable.com/api/v1/widget/accounts/example-studio?details=true",
        ),
        (
            "https://jagex-limited.workable.com/j/8AFE9A3D16",
            "workable",
            "api_url",
            "https://apply.workable.com/api/v1/widget/accounts/jagex-limited?details=true",
        ),
        (
            "https://example.recruitee.com/o/designer",
            "recruitee",
            "api_url",
            "https://example.recruitee.com/api/offers/",
        ),
        (
            "https://example.pinpointhq.com/postings/123",
            "pinpoint",
            "api_url",
            "https://example.pinpointhq.com/postings.json",
        ),
        (
            "https://example.teamtailor.com/jobs/123-gameplay",
            "teamtailor",
            "listing_url",
            "https://example.teamtailor.com/jobs",
        ),
        (
            "https://jobs.ashbyhq.com/example-studio/job/123",
            "ashby",
            "board_url",
            "https://jobs.ashbyhq.com/examplestudio",
        ),
        (
            "https://beamdog.bamboohr.com/careers",
            "bamboohr",
            "listing_url",
            "https://beamdog.bamboohr.com/careers",
        ),
        (
            "https://yallaplay.breezy.hr/jobs/game-designer",
            "breezy",
            "board_url",
            "https://yallaplay.breezy.hr/",
        ),
        (
            "https://lostboysinteractive.applytojob.com/apply",
            "jazzhr",
            "board_url",
            "https://lostboysinteractive.applytojob.com/apply",
        ),
        (
            "https://edix.fa.us2.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/jobs",
            "oracle_hcm",
            "site_path",
            "/hcmUI/CandidateExperience/en/sites/CX_1/jobs",
        ),
        (
            "https://example.jobs.personio.de/job/123",
            "personio",
            "feed_url",
            "https://example.jobs.personio.de/xml",
        ),
        (
            "https://tencent.wd1.myworkdayjobs.com/en-US/timi_careers?q=game",
            "workday",
            "listing_url",
            "https://tencent.wd1.myworkdayjobs.com/en-US/timi_careers?q=game",
        ),
    ],
)
def test_shared_provider_inference_preserves_provider_row_shapes(
    url: str, adapter: str, provider_key: str, provider_value: str
) -> None:
    row = provider_inference.infer_web_candidate(
        url,
        "Example Studio",
        nl_priority=True,
        discovery_method="web_search",
    )

    assert row is not None
    assert row["name"] == f"Example Studio ({provider_inference.PROVIDER_DISPLAY_NAMES[adapter]})"
    assert row["studio"] == "Example Studio"
    assert row["adapter"] == adapter
    assert row["nlPriority"] is True
    assert row["discoveryMethod"] == "web_search"
    assert row["discoveryStage"] == "web_provider"
    assert row["careersUrl"] == url
    assert row["evidenceTypes"] == ["web_provider_url"]
    assert row["evidenceSource"] == "url"
    assert row[provider_key] == provider_value


def test_shared_provider_inference_builds_oracle_hcm_identity_shape() -> None:
    url = (
        "https://fa-exhj-saasfaprod1.fa.ocs.oraclecloud.com/"
        "hcmUI/CandidateExperience/en/sites/CX_1/jobs?location=Viet+Nam"
    )
    row = provider_inference.infer_web_candidate(
        url,
        "Glass Egg",
        nl_priority=False,
    )

    assert row is not None
    assert row["adapter"] == "oracle_hcm"
    assert row["listing_url"] == url
    assert row["base_url"] == "https://fa-exhj-saasfaprod1.fa.ocs.oraclecloud.com"
    assert row["site_path"] == "/hcmUI/CandidateExperience/en/sites/CX_1/jobs"


def test_adapter_walk_reads_a_normalized_copy_of_the_pattern_table() -> None:
    """The walk's table is the shipped one, normalized once, and nothing else."""
    expected = tuple(
        (adapter, tuple(normalized_host(pattern) for pattern in patterns))
        for adapter, patterns in provider_inference._HOST_DOMAIN_PATTERNS
    )
    assert provider_inference._NORMALIZED_HOST_DOMAIN_PATTERNS == expected


@pytest.mark.parametrize(
    ("host", "adapter"),
    [
        ("boards.greenhouse.io", "greenhouse"),
        ("boards-api.greenhouse.io", "greenhouse"),
        ("boards.eu.greenhouse.io", "greenhouse"),
        ("jobs.ashbyhq.com", "ashby"),
        ("beamdog.bamboohr.com", "bamboohr"),
        ("bamboohr.com", "bamboohr"),
        ("yallaplay.breezy.hr", "breezy"),
        ("lostboysinteractive.applytojob.com", "jazzhr"),
        ("example.recruitee.com", "recruitee"),
        ("example.pinpointhq.com", "pinpoint"),
        ("apply.workable.com", "workable"),
        ("jagex-limited.workable.com", "workable"),
        ("example.teamtailor.com", "teamtailor"),
        ("app.dover.com", "dover"),
        ("example.jobs.personio.de", "personio"),
        ("tencent.wd1.myworkdayjobs.com", "workday"),
        ("breezy.hr", None),
        ("www.example.com", None),
    ],
)
def test_adapter_walk_agrees_with_the_domain_pattern_table(host: str, adapter: str | None) -> None:
    """Every table row resolves as the generic per-pattern helper would, and non-matches stay None."""
    expected = next(
        (
            name
            for name, patterns in provider_inference._HOST_DOMAIN_PATTERNS
            if any(host_matches_domain_pattern(host, pattern) for pattern in patterns)
        ),
        None,
    )
    assert adapter == expected, (host, adapter)
    assert provider_inference.infer_provider_adapter(host, "") == adapter


def test_the_hiring_app_host_is_not_a_board() -> None:
    """A `.greenhouse.io` suffix pattern would make every hiring-app URL a board."""
    assert provider_inference.infer_provider_adapter("my.greenhouse.io", "/jobs") is None


def test_shared_provider_inference_preserves_workable_hyphenated_account() -> None:
    row = provider_inference.infer_web_candidate(
        "https://apply.workable.com/jagex-limited/",
        "Jagex",
        nl_priority=False,
    )

    assert row is not None
    assert row["adapter"] == "workable"
    assert row["account"] == "jagex-limited"
    assert (
        row["api_url"]
        == "https://apply.workable.com/api/v1/widget/accounts/jagex-limited?details=true"
    )


def test_workable_candidate_uses_board_account_not_machine_hint() -> None:
    row = provider_inference.infer_web_candidate(
        "https://apply.workable.com/team-17-digital/llms.txt",
        "Everplay Group",
        nl_priority=False,
    )

    assert row is not None
    assert row["adapter"] == "workable"
    assert row["account"] == "team-17-digital"
    assert "llms.txt" not in row["api_url"]


def test_workable_widget_api_still_reads_the_account_segment() -> None:
    row = provider_inference.infer_web_candidate(
        "https://apply.workable.com/api/v1/widget/accounts/anzu",
        "Anzu",
        nl_priority=False,
    )

    assert row is not None
    assert row["adapter"] == "workable"
    assert row["account"] == "anzu"


def test_eu_lever_candidate_names_the_eu_board_and_api() -> None:
    row = provider_inference.infer_web_candidate(
        "https://jobs.eu.lever.co/quanticdream",
        "Quantic Dream",
        nl_priority=False,
    )

    assert row is not None
    assert row["adapter"] == "lever"
    assert row["account"] == "quanticdream"
    assert row["board_url"] == "https://jobs.eu.lever.co/quanticdream"
    assert row["api_url"] == "https://api.eu.lever.co/v0/postings/quanticdream?mode=json"


@pytest.mark.parametrize(
    ("url", "tenant"),
    make_admin_test_admin_bridge_ops_registry_86(),
)
def test_manual_inference_routes_a_measured_teamtailor_custom_domain(url: str, tenant: str) -> None:
    row = provider_inference.infer_manual_candidate(url, "Example Studio")

    assert row is not None
    assert row["adapter"] == "teamtailor"
    assert row["tenant"] == tenant
    assert row["listing_url"] == url
    assert source_identity(ensure_source_id(row)) == f"teamtailor:listing_url:{url}"


def test_url_shape_inference_still_refuses_a_custom_domain() -> None:
    """The measured manual table must not widen discovery's URL-shape walk."""
    assert (
        provider_inference.infer_web_candidate(
            "https://careers.codewizards.io/jobs",
            "Code Wizards",
            nl_priority=False,
        )
        is None
    )


def test_shared_provider_inference_rejects_unknown_and_empty_provider_tokens() -> None:
    assert (
        provider_inference.infer_web_candidate(
            "https://example.com/jobs",
            "Example",
            nl_priority=False,
        )
        is None
    )
    assert (
        provider_inference.infer_web_candidate(
            "https://jobs.ashbyhq.com/",
            "Example",
            nl_priority=False,
        )
        is None
    )
    assert (
        provider_inference.infer_web_candidate(
            "https://tencent.wd1.myworkdayjobs.com/",
            "Example",
            nl_priority=False,
        )
        is None
    )
    assert (
        provider_inference.infer_web_candidate(
            "https://breezy.hr/",
            "Example",
            nl_priority=False,
        )
        is None
    )
    assert (
        provider_inference.infer_web_candidate(
            "https://example.fa.ocs.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1/job/123",
            "Example",
            nl_priority=False,
        )
        is None
    )
    assert (
        provider_inference.infer_web_candidate(
            "https://example.oraclecloud.com/cloud/sign-in",
            "Example",
            nl_priority=False,
        )
        is None
    )
