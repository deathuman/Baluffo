"""Curated Ashby rows live in the active registry seed, not in an unwired CLI."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

ROOT = Path(__file__).resolve().parents[2]
SEED_PATH = ROOT / "data" / "defaults" / "source-registry-active.seed.json"

CURATED_ASHBY_ROWS = [
    ("Bigger Games", "https://jobs.ashbyhq.com/biggergames"),
    ("Battle Creek Games", "https://jobs.ashbyhq.com/battle-creek-games"),
    ("Day[9]'s Game Studio", "https://jobs.ashbyhq.com/day9"),
    ("Endgame", "https://jobs.ashbyhq.com/Endgame"),
    ("FS Studio", "https://jobs.ashbyhq.com/fs-studio"),
    ("Improbable", "https://jobs.ashbyhq.com/improbable"),
    ("Joyteractive", "https://jobs.ashbyhq.com/Joyteractive"),
    ("TapBlaze", "https://jobs.ashbyhq.com/tapblaze"),
    ("Voldex Games", "https://jobs.ashbyhq.com/voldex"),
    ("Voodoo", "https://jobs.ashbyhq.com/voodoo"),
]


def _seed_rows() -> list[dict[str, Any]]:
    return cast(list[dict[str, Any]], json.loads(SEED_PATH.read_text(encoding="utf-8")))


def test_active_seed_contains_every_curated_ashby_row() -> None:
    rows = _seed_rows()
    by_board = {
        str(row.get("board_url") or "").lower(): row
        for row in rows
        if str(row.get("adapter") or "").lower() == "ashby"
    }
    for studio, board_url in CURATED_ASHBY_ROWS:
        row = by_board.get(board_url.lower())
        assert row is not None, f"missing curated Ashby board {board_url}"
        assert row["adapter"] == "ashby"
        assert row["registryState"] == "active"
        assert row["candidateState"] == "live"
        assert row["enabledByDefault"] is True
        assert row["name"] == f"{studio} (Ashby)"
        assert row["studio"] == studio
        assert row["board_url"] == board_url
        assert row["careersUrl"] == board_url
        assert row["id"] == f"ashby:board_url:{board_url.lower()}"
        assert row["host"] == "jobs.ashbyhq.com"


def test_curated_ashby_rows_are_present_exactly_once() -> None:
    rows = _seed_rows()
    for _studio, board_url in CURATED_ASHBY_ROWS:
        matches = [
            row for row in rows if str(row.get("board_url") or "").lower() == board_url.lower()
        ]
        assert len(matches) == 1, f"{board_url} registered {len(matches)} times"
