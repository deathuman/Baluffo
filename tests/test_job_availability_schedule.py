import pytest

from src.jobs.availability_schedule import build_availability_sweep_plan


@pytest.fixture(autouse=True)
def _clear_direct_enforce_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("BALUFFO_AVAILABILITY_DIRECT_ENFORCE", raising=False)


def test_sweep_plans_every_eligible_row_including_same_domain_without_caps() -> None:
    lifecycle = {
        "saved": {
            "availabilityId": "availability_saved",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-01T00:00:00+00:00",
            "jobLink": "https://jobs.example.com/saved",
        },
        "old": {
            "availabilityId": "availability_old",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-06-01T00:00:00+00:00",
            "jobLink": "https://jobs.example.com/old",
        },
    }
    plan = build_availability_sweep_plan(
        lifecycle,
        {"rows": [{"availabilityId": "availability_saved", "priority": "saved_daily"}]},
        finished_at="2026-07-14T00:00:00+00:00",
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_saved",
        "availability_old",
    ]
    assert plan["selectedCount"] == 2
    assert plan["deferredCount"] == 0
    assert plan["degradedCoverage"] is False
    assert plan["healthTargetMet"] is False
    assert "maxChecks" not in plan
    assert "perDomainLimit" not in plan


def test_sweep_keeps_unavailable_saved_jobs_but_not_ordinary_unavailable_rows() -> None:
    lifecycle = {
        "active-saved": {
            "availabilityId": "availability_active_saved",
            "availabilityStatus": "unavailable",
            "jobLink": "https://one.example/jobs/1",
        },
        "terminal-saved": {
            "availabilityId": "availability_terminal_saved",
            "availabilityStatus": "unavailable",
            "jobLink": "https://two.example/jobs/2",
        },
        "ordinary": {
            "availabilityId": "availability_ordinary",
            "availabilityStatus": "unavailable",
            "jobLink": "https://three.example/jobs/3",
        },
    }
    plan = build_availability_sweep_plan(
        lifecycle,
        {
            "rows": [
                {"availabilityId": "availability_terminal_saved", "priority": "saved_rotation"},
                {"availabilityId": "availability_active_saved", "priority": "saved_daily"},
            ]
        },
        finished_at="2026-07-14T00:00:00+00:00",
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_active_saved",
        "availability_terminal_saved",
    ]
    assert plan["activeCount"] == 0
    assert plan["verifiedWithinSevenDaysCount"] == 0


def test_sweep_includes_private_custom_rows_without_counting_them_in_public_health() -> None:
    plan = build_availability_sweep_plan(
        {
            "canonical": {
                "availabilityId": "availability_public",
                "availabilityStatus": "available",
                "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
                "jobLink": "https://public.example/jobs/1",
            }
        },
        {
            "schemaVersion": 2,
            "rows": [
                {
                    "availabilityId": "availability_custom_1",
                    "jobLink": "https://custom.example/jobs/2",
                    "priority": "saved_daily",
                    "scope": "custom_saved",
                }
            ],
        },
        finished_at="2026-07-14T00:00:00+00:00",
    )

    custom = next(row for row in plan["rows"] if row["availabilityId"] == "availability_custom_1")
    assert custom["scope"] == "custom_saved"
    assert plan["activeCount"] == 1
    assert plan["verifiedWithinSevenDaysCoverage"] == 1.0


def test_sweep_prioritizes_custom_saved_definitive_checkpoint_before_unverified_rows() -> None:
    lifecycle = {
        "saved-unverified": {
            "availabilityId": "availability_saved_unverified",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://one.example/jobs/saved",
        }
    }
    manifest = {
        "schemaVersion": 2,
        "rows": [
            {
                "availabilityId": "availability_saved_unverified",
                "jobLink": "https://one.example/jobs/saved",
                "priority": "saved_daily",
                "scope": "canonical",
            },
            {
                "availabilityId": "availability_custom_closed",
                "jobLink": "https://custom.example/jobs/closed",
                "priority": "saved_rotation",
                "scope": "custom_saved",
            },
            {
                "availabilityId": "availability_custom_open",
                "jobLink": "https://custom.example/jobs/open",
                "priority": "saved_daily",
                "scope": "custom_saved",
            },
        ],
    }
    plan = build_availability_sweep_plan(
        lifecycle,
        manifest,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={
            "rows": [
                {
                    "availabilityId": "availability_custom_closed",
                    "checkedAt": "2026-07-14T11:00:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "definitive",
                }
            ]
        },
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_custom_closed",
        "availability_saved_unverified",
        "availability_custom_open",
    ]


def test_sweep_prioritizes_definitive_404_410_checkpoints_over_unverified_rows() -> None:
    lifecycle = {
        "saved-unverified": {
            "availabilityId": "availability_saved_unverified",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://one.example/jobs/saved",
        },
        "known-closed": {
            "availabilityId": "availability_known_closed",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://two.example/jobs/closed",
        },
        "ambiguous-closed": {
            "availabilityId": "availability_ambiguous_closed",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://three.example/jobs/ambiguous",
        },
        "unverified-checkpoint": {
            "availabilityId": "availability_unverified_checkpoint",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://four.example/jobs/unverified",
        },
    }
    plan = build_availability_sweep_plan(
        lifecycle,
        {"rows": [{"availabilityId": "availability_saved_unverified", "priority": "saved_daily"}]},
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={
            "rows": [
                {
                    "availabilityId": "availability_known_closed",
                    "checkedAt": "2026-07-14T11:30:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "definitive",
                },
                {
                    "availabilityId": "availability_ambiguous_closed",
                    "checkedAt": "2026-07-14T11:40:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "ambiguous",
                },
                {
                    "availabilityId": "availability_unverified_checkpoint",
                    "checkedAt": "2026-07-14T11:50:00+00:00",
                    "kind": "direct_unverified",
                    "confidence": "unknown",
                },
            ]
        },
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_known_closed",
        "availability_saved_unverified",
        "availability_ambiguous_closed",
        "availability_unverified_checkpoint",
    ]


def test_sweep_selects_known_closed_checkpoint_before_an_unchecked_pool() -> None:
    lifecycle = {
        f"unchecked-{index}": {
            "availabilityId": f"availability_unchecked_{index}",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": f"https://site{index}.example/jobs/{index}",
        }
        for index in range(6)
    }
    lifecycle["known-closed"] = {
        "availabilityId": "availability_known_closed",
        "availabilityStatus": "available",
        "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
        "jobLink": "https://closed.example/jobs/1",
    }

    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={
            "rows": [
                {
                    "availabilityId": "availability_known_closed",
                    "checkedAt": "2026-07-14T11:00:00+00:00",
                    "kind": "direct_closed",
                    "confidence": "definitive",
                }
            ]
        },
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_known_closed",
        *[f"availability_unchecked_{index}" for index in range(6)],
    ]
    assert plan["selectedCount"] == 7
    assert plan["deferredCount"] == 0


def test_sweep_rotates_from_durable_direct_checkpoints() -> None:
    lifecycle = {
        "checked": {
            "availabilityId": "availability_checked",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://one.example/jobs/checked",
        },
        "unchecked": {
            "availabilityId": "availability_unchecked",
            "availabilityStatus": "available",
            "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
            "jobLink": "https://two.example/jobs/unchecked",
        },
    }

    plan = build_availability_sweep_plan(
        lifecycle,
        None,
        finished_at="2026-07-14T12:00:00+00:00",
        direct_checkpoints={
            "rows": [
                {
                    "availabilityId": "availability_checked",
                    "checkedAt": "2026-07-14T11:00:00+00:00",
                    "kind": "direct_live",
                    "confidence": "definitive",
                }
            ]
        },
    )

    assert [row["availabilityId"] for row in plan["rows"]] == [
        "availability_unchecked",
        "availability_checked",
    ]
    assert plan["directCheckedWithinSevenDaysCount"] == 1
    assert plan["directCheckedWithinSevenDaysCoverage"] == 0.5


def test_sweep_mode_defaults_to_shadow_without_the_enforce_flag() -> None:
    plan = build_availability_sweep_plan(
        {
            "row": {
                "availabilityId": "availability_row",
                "availabilityStatus": "available",
                "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
                "jobLink": "https://one.example/jobs/1",
            }
        },
        None,
        finished_at="2026-07-14T00:00:00+00:00",
    )

    assert plan["mode"] == "shadow"


@pytest.mark.parametrize("flag_value", ["1", "true", "YES", " on "])
def test_sweep_mode_reflects_direct_enforcement_flag(
    monkeypatch: pytest.MonkeyPatch, flag_value: str
) -> None:
    monkeypatch.setenv("BALUFFO_AVAILABILITY_DIRECT_ENFORCE", flag_value)

    plan = build_availability_sweep_plan(
        {
            "row": {
                "availabilityId": "availability_row",
                "availabilityStatus": "available",
                "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
                "jobLink": "https://one.example/jobs/1",
            }
        },
        None,
        finished_at="2026-07-14T00:00:00+00:00",
    )

    assert plan["mode"] == "enforced"


def test_sweep_mode_stays_shadow_for_non_truthy_flag_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for flag_value in ["", "0", "false", "off"]:
        monkeypatch.setenv("BALUFFO_AVAILABILITY_DIRECT_ENFORCE", flag_value)

        plan = build_availability_sweep_plan(
            {
                "row": {
                    "availabilityId": "availability_row",
                    "availabilityStatus": "available",
                    "availabilityVerifiedAt": "2026-07-14T00:00:00+00:00",
                    "jobLink": "https://one.example/jobs/1",
                }
            },
            None,
            finished_at="2026-07-14T00:00:00+00:00",
        )

        assert plan["mode"] == "shadow", flag_value
