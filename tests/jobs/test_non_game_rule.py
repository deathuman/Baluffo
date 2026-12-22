"""Shared non-game safety rule: signal families, guards, priority and partition."""

from __future__ import annotations

from src.jobs.game_detection import looks_like_game_job
from src.jobs.non_game_rule import (
    classify_non_game_row,
    classify_non_game_rows,
    is_clearly_non_game_row,
)


def _row(title: str, company: str, **extra: object) -> dict[str, object]:
    row: dict[str, object] = {"title": title, "company": company}
    row.update(extra)
    return row


def test_safe_row_has_no_game_dev_signal() -> None:
    verdict = classify_non_game_row(_row("Staff Site Reliability Engineer", "Zscaler"))
    assert verdict["bucket"] == "safe"
    assert verdict["reason"] == "no_game_dev_signal"
    assert is_clearly_non_game_row(_row("Shift Manager", "Dominos"))


def test_known_game_studio_is_at_risk() -> None:
    verdict = classify_non_game_row(_row("Accountant", "Ubisoft"))
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "known_game_studio"
    assert verdict["signals"] == ["studio:ubisoft"]


def test_known_game_studio_from_ats_url_slug() -> None:
    verdict = classify_non_game_row(
        _row("Accountant", "Unknown", url="https://job-boards.greenhouse.io/ubisoft/jobs/1")
    )
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "known_game_studio"


def test_known_game_studio_from_workday_first_two_path_segments() -> None:
    # Workday URLs carry the employer in the first two path segments.
    verdict = classify_non_game_row(
        _row(
            "Accountant",
            "Unknown",
            url="https://acme.wd5.myworkdayjobs.com/UbisoftCareers/job/Austin/1",
        )
    )
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "known_game_studio"


def test_gambling_operator_is_doubtful() -> None:
    verdict = classify_non_game_row(_row("Data Analyst", "DraftKings"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "gambling_or_igaming_operator"


def test_gambling_company_word_is_doubtful() -> None:
    verdict = classify_non_game_row(_row("Analyst", "Acme Casino"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "gambling_or_igaming_operator"


def test_vfx_animation_company_is_at_risk() -> None:
    verdict = classify_non_game_row(_row("Producer", "Framestore"))
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "vfx_animation_post_company"


def test_game_tool_company_is_at_risk() -> None:
    verdict = classify_non_game_row(_row("People Partner", "VRChat"))
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "game_tools_or_engine_company"


def test_gaming_adjacent_company_is_doubtful() -> None:
    verdict = classify_non_game_row(_row("Community Manager", "Discord"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "gaming_adjacent_platform_toys_or_esports"


def test_game_source_is_at_risk() -> None:
    verdict = classify_non_game_row(
        _row(
            "Accountant",
            "Acme",
            source="static_source::static:listing_url:https://gamejobs.work/category/environment-artist",
        )
    )
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "game_source"


def test_sector_game_is_at_risk() -> None:
    verdict = classify_non_game_row(_row("Accountant", "Acme", sector="Game"))
    assert verdict["bucket"] == "at_risk"
    assert verdict["reason"] == "sector_game"
    assert not is_clearly_non_game_row(_row("Accountant", "Acme", sector="Game"))


def test_strong_title_is_at_risk() -> None:
    for title in (
        "Senior Gameplay Engineer",
        "Level Designer",
        "Technical Artist",
        "3D Character Artist",
        "Quest Designer",
        "Godot Developer",
        "Rive-аніматор",
    ):
        verdict = classify_non_game_row(_row(title, "Acme"))
        assert verdict["bucket"] == "at_risk", title
        assert verdict["reason"] == "game_dev_title", title


def test_industry_sheet_source_is_doubtful() -> None:
    verdict = classify_non_game_row(_row("Accountant", "Acme", source="google_sheets_1er2oaxo"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "game_or_animation_industry_sheet_source"
    verdict = classify_non_game_row(_row("Accountant", "Acme", source="google_sheets_1mvqhxat"))
    assert verdict["bucket"] == "doubtful"


def test_studio_or_entertainment_company_word_only_is_doubtful() -> None:
    verdict = classify_non_game_row(_row("Accountant", "Acme Entertainment"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "studio_or_entertainment_company_only"


def test_weak_art_design_qa_producer_title_is_doubtful() -> None:
    for title in ("Product Designer", "QA Tester", "Producer", "Motion Designer"):
        verdict = classify_non_game_row(_row(title, "Acme"))
        assert verdict["bucket"] == "doubtful", title
        assert (
            verdict["reason"] == "generic_art_design_qa_producer_engine_title_at_non_game_company"
        ), title


def test_seniority_level_text_is_not_a_game_signal() -> None:
    for title in ("Mid-Level Accountant", "Level 1-6 Support Analyst", "Entry Level Engineer"):
        assert is_clearly_non_game_row(_row(title, "Acme")), title


# --- look-alike guards ---------------------------------------------------------------


def test_rebellions_is_not_rebellion() -> None:
    assert is_clearly_non_game_row(_row("Engineer", "Rebellions Semiconductor"))
    verdict = classify_non_game_row(_row("Engineer", "Rebellion"))
    assert verdict["reason"] == "known_game_studio"
    assert verdict["bucket"] == "at_risk"


def test_little_caesars_is_not_caesars() -> None:
    assert is_clearly_non_game_row(_row("Shift Manager", "Little Caesars"))
    verdict = classify_non_game_row(_row("Analyst", "Caesars"))
    assert verdict["reason"] == "gambling_or_igaming_operator"


def test_gomotive_and_sonic_automotive_are_not_motive() -> None:
    assert is_clearly_non_game_row(_row("Technician", "Gomotive"))
    assert is_clearly_non_game_row(_row("Technician", "Sonic Automotive"))
    assert classify_non_game_row(_row("Engineer", "Motive Studio"))["reason"] == "known_game_studio"


def test_condenast_is_not_a_list_name_and_community_stays_v1_held() -> None:
    assert is_clearly_non_game_row(_row("Editor", "Condé Nast"))
    # v1's substring keyword "unity" flagged Community Health; the v1 hold floor
    # keeps that already-published row instead of releasing it.
    community = classify_non_game_row(_row("Manager", "Community Health Network"))
    assert community["reason"] == "v1_flag_retained"
    assert community["bucket"] == "at_risk"
    assert classify_non_game_row(_row("Engineer", "Unity Technologies"))["bucket"] == "at_risk"


def test_short_brand_matches_exact_token_only_and_never_urls() -> None:
    assert classify_non_game_row(_row("Analyst", "2K Games"))["reason"] == "known_game_studio"
    assert is_clearly_non_game_row(_row("Analyst", "2Kapture Analytics"))
    # A short brand in a URL slug must not match.
    row = _row("Accountant", "Acme", url="https://job-boards.greenhouse.io/easygo/jobs/1")
    assert classify_non_game_row(row)["reason"] == "gambling_or_igaming_operator"
    assert is_clearly_non_game_row(_row("Analyst", "Acme", url="https://example.com/jobs/2k"))


def test_v1_held_row_is_never_released_to_safe() -> None:
    # v1 weak-title words removed in v2 stay held as the v1 floor.
    verdict = classify_non_game_row(_row("Test Engineer", "AMD"))
    assert verdict["bucket"] == "doubtful"
    assert verdict["reason"] == "v1_flag_retained"
    assert is_clearly_non_game_row(_row("Warehouse Coordinator", "Acme"))


# --- priority order ------------------------------------------------------------------


def test_priority_order_prefers_gambling_then_studio_then_vfx_then_title() -> None:
    assert (
        classify_non_game_row(_row("Game Designer", "DraftKings"))["reason"]
        == "gambling_or_igaming_operator"
    )
    assert classify_non_game_row(_row("Producer", "Ubisoft"))["reason"] == "known_game_studio"
    assert (
        classify_non_game_row(_row("Game Designer", "Framestore"))["reason"]
        == "vfx_animation_post_company"
    )
    assert (
        classify_non_game_row(_row("Accountant", "Ubisoft", sector="Game"))["reason"]
        == "known_game_studio"
    )
    assert classify_non_game_row(_row("Game Designer", "Acme"))["reason"] == "game_dev_title"


# --- partition -----------------------------------------------------------------------


def test_classify_non_game_rows_partitions_every_row_without_a_cap() -> None:
    rows = [
        _row("Staff Engineer", "Zscaler"),
        _row("Marketing Manager", "Hasbro"),
        _row("Accountant", "Ubisoft"),
        *(_row("Shift Manager", "Dominos") for _ in range(50)),
    ]
    verdicts = classify_non_game_rows(rows)
    assert len(verdicts) == len(rows)
    buckets = [verdict["bucket"] for verdict in verdicts]
    assert buckets.count("safe") == 51
    assert buckets.count("doubtful") == 1
    assert buckets.count("at_risk") == 1


def test_looks_like_game_job_uses_the_shared_rule_and_keeps_role_gate() -> None:
    assert looks_like_game_job("Gameplay Programmer", "Pixel Forge")
    assert looks_like_game_job("Accountant", "Acme", sector="Game")
    assert not looks_like_game_job("Staff Site Reliability Engineer", "Zscaler")
    assert not looks_like_game_job("Marketing Manager, Europe", "Roblox")
    assert not looks_like_game_job("Office Coordinator", "Hangar 13")
