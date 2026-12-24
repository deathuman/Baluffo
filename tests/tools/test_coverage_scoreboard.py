"""Delivery is a kept count, not a registered row.

The scoreboard separates three populations the registry alone cannot: sources that
deliver openings, sources that answered and kept nothing in every report read, and
sources that did not appear at all.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from tools.coverage_scoreboard import (
    build_scoreboard,
    load_registry_rows,
    main,
    render_scoreboard,
)

REGISTRY = [
    {"id": "lever:account:acme", "adapter": "lever", "name": "Acme"},
    {"id": "static_source::static:listing_url:https://empty.example", "adapter": "static"},
]

REPORTS = [
    {
        "sources": [
            {"name": "Acme", "status": "ok", "keptCount": 2},
            {
                "name": "static_source::static:listing_url:https://empty.example",
                "status": "ok",
                "keptCount": 0,
            },
        ]
    },
    {
        "sources": [
            {"name": "Acme", "status": "ok", "keptCount": 3},
            {
                "name": "static_source::static:listing_url:https://empty.example",
                "status": "ok",
                "keptCount": 0,
            },
        ]
    },
]


def test_delivery_is_summed_across_reports_and_zero_delivery_is_sized() -> None:
    summary = build_scoreboard(REGISTRY, REPORTS)

    assert summary["activeRegistryRows"] == 2
    assert summary["reportsRead"] == 2
    assert summary["sourcesSeen"] == 2
    assert summary["deliveringSources"] == 1
    assert summary["deliveringOpenings"] == 5
    assert summary["zeroDeliverySources"] == 1
    assert summary["top"][0] == {"name": "Acme", "openings": 5, "adapter": "lever"}


def test_a_source_that_delivered_once_is_not_zero_delivery() -> None:
    reports = [
        REPORTS[0],
        {"sources": [{"name": "Acme", "status": "ok", "keptCount": 0}]},
    ]

    summary = build_scoreboard(REGISTRY, reports)

    assert summary["deliveringSources"] == 1
    assert [row["name"] for row in summary["zeroDelivery"]] == [
        "static_source::static:listing_url:https://empty.example"
    ]


def test_the_adapter_rollup_counts_delivering_sources_only() -> None:
    summary = build_scoreboard(REGISTRY, REPORTS)

    assert summary["byAdapter"] == [{"adapter": "lever", "sources": 1, "openings": 5}]


def test_a_report_adapter_names_an_aggregate_the_registry_does_not_hold() -> None:
    reports = [
        {
            "sources": [
                {
                    "name": "greenhouse_boards",
                    "adapter": "greenhouse",
                    "status": "ok",
                    "keptCount": 4,
                }
            ]
        }
    ]

    summary = build_scoreboard([], reports)

    assert summary["top"] == [{"name": "greenhouse_boards", "openings": 4, "adapter": "greenhouse"}]
    assert summary["byAdapter"] == [{"adapter": "greenhouse", "sources": 1, "openings": 4}]


def test_an_empty_sqlite_table_falls_back_to_the_json_export(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("create table source_registry_rows (bucket text, payload_json text)")
        conn.commit()
    finally:
        conn.close()
    json_path = tmp_path / "active.json"
    json_path.write_text(
        json.dumps([{"id": "lever:account:acme", "adapter": "lever"}]), encoding="utf-8"
    )

    rows = load_registry_rows(json_path=json_path, db_path=db_path)

    assert rows == [{"id": "lever:account:acme", "adapter": "lever"}]


def test_sqlite_rows_are_filtered_to_the_current_generation(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("create table storage_authority_modes (surface text, mode text)")
        conn.execute("insert into storage_authority_modes values ('sourceRegistry', 'sqlite')")
        conn.execute("create table source_registry_state (id integer, current_generation text)")
        conn.execute("insert into source_registry_state values (1, 'gen-current')")
        conn.execute(
            "create table source_registry_rows "
            "(registry_generation text, bucket text, payload_json text)"
        )
        conn.executemany(
            "insert into source_registry_rows values (?, 'active', ?)",
            [
                ("gen-old", json.dumps({"id": "old:1", "adapter": "lever"})),
                ("gen-current", json.dumps({"id": "new:1", "adapter": "lever"})),
                ("gen-current", json.dumps({"id": "new:2", "adapter": "static"})),
            ],
        )
        conn.commit()
    finally:
        conn.close()

    rows = load_registry_rows(json_path=None, db_path=db_path)

    assert sorted(row["id"] for row in rows) == ["new:1", "new:2"]


def test_json_authority_uses_the_export_not_stale_sqlite_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("create table storage_authority_modes (surface text, mode text)")
        conn.execute("insert into storage_authority_modes values ('sourceRegistry', 'json')")
        conn.execute("create table source_registry_state (id integer, current_generation text)")
        conn.execute("insert into source_registry_state values (1, 'gen-old')")
        conn.execute(
            "create table source_registry_rows "
            "(registry_generation text, bucket text, payload_json text)"
        )
        conn.execute(
            "insert into source_registry_rows values ('gen-old', 'active', ?)",
            (json.dumps({"id": "old:1", "adapter": "lever"}),),
        )
        conn.commit()
    finally:
        conn.close()
    json_path = tmp_path / "active.json"
    json_path.write_text(json.dumps([{"id": "export:1", "adapter": "lever"}]), encoding="utf-8")

    rows = load_registry_rows(json_path=json_path, db_path=db_path)

    assert rows == [{"id": "export:1", "adapter": "lever"}]


def test_an_empty_registry_refuses_to_print_a_zero_scoreboard(tmp_path: Path) -> None:
    db_path = tmp_path / "registry.db"
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("create table source_registry_rows (bucket text, payload_json text)")
        conn.commit()
    finally:
        conn.close()
    report = tmp_path / "report.json"
    report.write_text(json.dumps({"sources": []}), encoding="utf-8")

    with pytest.raises(SystemExit, match="no registry rows"):
        main(["--registry-db", str(db_path), "--report", str(report)])


def test_the_markdown_names_the_numbers() -> None:
    text = render_scoreboard(build_scoreboard(REGISTRY, REPORTS))

    assert "# Openings per source" in text
    assert "Sources that answered `ok` with zero openings" in text
    assert "| 5 | lever | `Acme` |" in text
