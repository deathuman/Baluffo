#!/usr/bin/env python3
"""Rank sources by the openings they actually deliver, and size the long tail.

Coverage work needs a different number from "registered": a source earns its slot when
a fetch run keeps a non-zero count of its openings. This tool reads the active registry
rows from SQLite or a JSON export, plus one or more fetch reports, then answers three
questions:

* which sources deliver, and how many openings each one carries;
* how many active sources deliver nothing at all;
* which sources answered HTTP 200 and kept zero in every report read.

It is read-only. No registry or state row is written.

    # SQLite authority with rows:
    python tools/coverage_scoreboard.py --registry-db data/baluffo-runtime.db \\
        --report report-1.json --report report-2.json
    # JSON-authority checkout (the local SQLite is empty):
    python tools/coverage_scoreboard.py \\
        --registry data/defaults/source-registry-active.seed.json \\
        --report _out/jobs-fetch-report.json --out _out/coverage-scoreboard.md
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def load_registry_rows(*, json_path: Path | None, db_path: Path | None) -> list[dict[str, Any]]:
    """Active registry rows from the SQLite authority or a JSON export."""
    if db_path and db_path.exists():
        rows: list[dict[str, Any]] = []
        try:
            conn = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=ro", uri=True)
        except sqlite3.Error:
            conn = None
        if conn is not None:
            try:
                tables = {
                    str(row[0])
                    for row in conn.execute("select name from sqlite_master where type='table'")
                }
                authority_mode = ""
                if "storage_authority_modes" in tables:
                    mode_row = conn.execute(
                        "select mode from storage_authority_modes where surface='sourceRegistry'"
                    ).fetchone()
                    authority_mode = str(mode_row[0] or "").strip().lower() if mode_row else ""
                current_generation = ""
                if "source_registry_state" in tables:
                    state_row = conn.execute(
                        "select current_generation from source_registry_state where id = 1"
                    ).fetchone()
                    current_generation = str(state_row[0] or "").strip() if state_row else ""
                if authority_mode != "json" and "source_registry_rows" in tables:
                    if current_generation:
                        query = (
                            "select payload_json from source_registry_rows "
                            "where bucket = 'active' and registry_generation = ?"
                        )
                        params: tuple[Any, ...] = (current_generation,)
                    else:
                        query = (
                            "select payload_json from source_registry_rows where bucket = 'active'"
                        )
                        params = ()
                    for (payload,) in conn.execute(query, params):
                        try:
                            row = json.loads(payload or "{}")
                        except (TypeError, ValueError):
                            continue
                        if isinstance(row, Mapping):
                            rows.append(dict(row))
                    if rows or current_generation:
                        return rows
                    # An empty legacy table is not evidence that the registry is
                    # empty: fall through to the export when one was passed.
            except sqlite3.Error:
                pass
            finally:
                conn.close()
    if json_path and json_path.exists():
        raw = json.loads(json_path.read_text(encoding="utf-8"))
        rows = raw if isinstance(raw, list) else raw.get("rows") or []
        return [dict(row) for row in rows if isinstance(row, Mapping)]
    return []


def _adapter_for_source(
    name: str,
    *,
    by_id: Mapping[str, str],
    by_name: Mapping[str, str],
) -> str:
    if name in by_id:
        return by_id[name]
    if name in by_name:
        return by_name[name]
    if name.startswith("static_source::"):
        return "static"
    return ""


def _adapter_from_id(value: str) -> str:
    head = str(value or "").split(":", 1)[0]
    return head if head and head != "static" else ("static" if head else "")


def build_scoreboard(
    registry_rows: Sequence[Mapping[str, Any]],
    reports: Sequence[Mapping[str, Any]],
    *,
    top: int = 40,
) -> dict[str, Any]:
    """Delivery summary over the given reports.

    ``appearances`` counts the reports in which a source row was present; a source that
    only sometimes runs is not evidence of a stable zero until it has appeared more than
    once, and the report says how many runs were read.
    """
    by_id: dict[str, str] = {}
    by_name: dict[str, str] = {}
    for row in registry_rows:
        source_id = str(row.get("id") or "")
        adapter = str(row.get("adapter") or _adapter_from_id(source_id))
        if source_id and adapter:
            by_id[source_id] = adapter
        name = str(row.get("name") or row.get("studio") or "")
        if name and adapter:
            by_name[name] = adapter

    totals: dict[str, int] = {}
    appearances: dict[str, int] = {}
    zero_runs: dict[str, int] = {}
    last_status: dict[str, str] = {}
    report_adapters: dict[str, str] = {}
    for report in reports:
        rows = report.get("sources")
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            name = str(row.get("name") or "")
            if not name:
                continue
            kept = int(row.get("keptCount") or 0)
            totals[name] = totals.get(name, 0) + kept
            appearances[name] = appearances.get(name, 0) + 1
            adapter = str(row.get("adapter") or "").strip()
            if adapter:
                report_adapters[name] = adapter
            status = str(row.get("status") or "")
            last_status[name] = status
            if kept == 0 and status == "ok":
                zero_runs[name] = zero_runs.get(name, 0) + 1

    def adapter_for(name: str) -> str:
        return report_adapters.get(name) or _adapter_for_source(name, by_id=by_id, by_name=by_name)

    delivering = [
        {
            "name": name,
            "openings": kept,
            "adapter": adapter_for(name),
        }
        for name, kept in totals.items()
        if kept > 0
    ]
    delivering.sort(key=lambda row: (-row["openings"], row["name"]))

    zero_delivery = [
        {
            "name": name,
            "reports": runs,
            "adapter": adapter_for(name),
            "lastStatus": last_status.get(name, ""),
        }
        for name, runs in zero_runs.items()
        if runs == appearances.get(name, 0) and totals.get(name, 0) == 0
    ]
    zero_delivery.sort(key=lambda row: (-row["reports"], row["name"]))

    adapter_rollup: dict[str, dict[str, int]] = {}
    for row in delivering:
        bucket = adapter_rollup.setdefault(
            row["adapter"] or "unknown", {"sources": 0, "openings": 0}
        )
        bucket["sources"] += 1
        bucket["openings"] += int(row["openings"])

    return {
        "activeRegistryRows": len(registry_rows),
        "reportsRead": len(reports),
        "sourcesSeen": len(totals),
        "deliveringSources": len(delivering),
        "deliveringOpenings": sum(int(row["openings"]) for row in delivering),
        "zeroDeliverySources": len(zero_delivery),
        "top": delivering[: max(1, int(top))],
        "zeroDelivery": zero_delivery[: max(1, int(top))],
        "byAdapter": [
            {"adapter": adapter, **counts} for adapter, counts in sorted(adapter_rollup.items())
        ],
    }


def render_scoreboard(summary: Mapping[str, Any]) -> str:
    lines = [
        "# Openings per source",
        "",
        f"Active rows in the input registry: **{summary['activeRegistryRows']}**  ",
        f"Reports read: **{summary['reportsRead']}**  ",
        (
            f"Sources seen: **{summary['sourcesSeen']}**; delivering: "
            f"**{summary['deliveringSources']}** "
            f"({summary['deliveringSources'] / max(1, int(summary['sourcesSeen'])):.0%}); "
            f"openings kept: **{summary['deliveringOpenings']}**"
        ),
        f"Sources that answered `ok` with zero openings in every report read: "
        f"**{summary['zeroDeliverySources']}**",
        "",
        "## Top sources by kept openings",
        "",
        "| openings | adapter | source |",
        "|---:|---|---|",
    ]
    for row in summary["top"]:
        lines.append(f"| {row['openings']} | {row['adapter'] or '?'} | `{row['name'][:90]}` |")
    lines += [
        "",
        "## Zero-delivery sources",
        "",
        "These answered and kept nothing. A row here is a coverage slot that costs a fetch",
        "on every run; the no-jobs recheck schedule keeps it out of the way between checks.",
        "",
        "| reports | adapter | source | last status |",
        "|---:|---|---|---|",
    ]
    for row in summary["zeroDelivery"]:
        lines.append(
            f"| {row['reports']} | {row['adapter'] or '?'} | `{row['name'][:90]}` | "
            f"{row['lastStatus']} |"
        )
    lines += [
        "",
        "## By adapter",
        "",
        "| adapter | delivering sources | openings |",
        "|---|---:|---:|",
    ]
    for row in summary["byAdapter"]:
        lines.append(f"| {row['adapter']} | {row['sources']} | {row['openings']} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry", type=Path, help="active registry JSON export")
    parser.add_argument(
        "--registry-db",
        type=Path,
        help="SQLite registry authority (must hold rows; pass --registry for a JSON export)",
    )
    parser.add_argument(
        "--report",
        action="append",
        type=Path,
        default=[],
        help="jobs-fetch-report.json; repeat for a multi-run view",
    )
    parser.add_argument("--out", type=Path, help="write the markdown here")
    parser.add_argument("--top", type=int, default=40)
    args = parser.parse_args(argv)

    if not args.registry and not args.registry_db:
        raise SystemExit("pass --registry or --registry-db")
    for option, path in (("--registry", args.registry), ("--registry-db", args.registry_db)):
        if path is not None and not path.exists():
            raise SystemExit(f"missing {option} file: {path}")
    if not args.report:
        raise SystemExit("at least one --report is required")
    for path in args.report:
        if not path.exists():
            raise SystemExit(f"missing report file: {path}")

    rows = load_registry_rows(json_path=args.registry, db_path=args.registry_db)
    if not rows:
        raise SystemExit("no registry rows: pass --registry <export> for a JSON-authority checkout")
    reports = [json.loads(path.read_text(encoding="utf-8")) for path in args.report]
    summary = build_scoreboard(rows, reports, top=args.top)
    text = render_scoreboard(summary)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
        print(f"written: {args.out}")
    print(
        f"sources seen: {summary['sourcesSeen']}; delivering: {summary['deliveringSources']}; "
        f"zero in every report: {summary['zeroDeliverySources']}; "
        f"openings: {summary['deliveringOpenings']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
