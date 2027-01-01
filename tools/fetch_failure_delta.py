#!/usr/bin/env python3
"""Name a failure-class spike in one run instead of after 526 rows.

`failureClass` answers "can a retry help". The class *counts* answer a different
question: did this run break something? The IPv6 regression in fetch_a7225e7489 showed
up as a burst of `invalid_url`; a per-class comparison against the previous run would
have named it immediately, without reading a single source row.

The history is a small append-only file. Each run records its own counts, and the tool
compares the current report with the entry before it. The first run has no baseline, so
it records the counts and raises no alarm. A later class that doubles is an alarm; so is
a class that appears with at least `--minimum` rows. Single new rows are noise.

    python tools/fetch_failure_delta.py --current _out/jobs-fetch-report.json
    python tools/fetch_failure_delta.py --current report.json --fail-on-alarm
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.shared.failure_class import resolve_failure_class  # noqa: E402

DEFAULT_HISTORY = Path("_out") / "fetch-failure-class-history.json"


def failure_class_counts(report: dict[str, Any]) -> dict[str, int]:
    """Failure class -> failed-row count for one fetch report.

    The report stamps ``failureClass`` on every source row, including a successful
    zero-kept row (``no_jobs``). That row is a coverage result, not a failure, so it is
    not counted here. Counting only failed rows keeps the class total equal to the
    failed-source total, and a class spike then means a code change or a batch of dead
    boards, not the ordinary zero-kept population.
    """
    rows = report.get("sources")
    if not isinstance(rows, list):
        rows = []
    counts: dict[str, int] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("status") or "").lower() not in {"error", "failed"}:
            continue
        failure_class = resolve_failure_class(row)
        if not failure_class:
            continue
        counts[failure_class] = counts.get(failure_class, 0) + 1
    return counts


def compare_failure_class_counts(
    current: dict[str, int],
    previous: dict[str, int] | None,
    *,
    threshold: float = 2.0,
    minimum: int = 3,
) -> list[dict[str, Any]]:
    """Classes that doubled (or appeared) since the previous run.

    ``minimum`` keeps a single new row from raising a report line: one 429 is a fact,
    twelve are a change. The comparison is per class, so a run that trades 300 dead
    boards for 300 timeouts raises two alarms instead of one net zero. ``None`` means
    there is no baseline yet: every class would look new, so no alarm is raised.
    """
    if previous is None:
        return []
    alarms: list[dict[str, Any]] = []
    for failure_class, count in sorted(current.items()):
        count = int(count or 0)
        if count < max(1, int(minimum)):
            continue
        prior = int(previous.get(failure_class, 0) or 0)
        if prior == 0:
            alarms.append(
                {
                    "class": failure_class,
                    "current": count,
                    "previous": 0,
                    "ratio": None,
                    "reason": "new",
                }
            )
            continue
        if count >= prior * float(threshold):
            alarms.append(
                {
                    "class": failure_class,
                    "current": count,
                    "previous": prior,
                    "ratio": round(count / prior, 2),
                    "reason": "doubled",
                }
            )
    return alarms


def load_history(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if isinstance(raw, list):
        return [row for row in raw if isinstance(row, dict)]
    rows = raw.get("runs") if isinstance(raw, dict) else None
    return [row for row in rows or [] if isinstance(row, dict)]


def save_history(path: Path, runs: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"runs": runs[-50:]}, indent=2, ensure_ascii=False), encoding="utf-8"
    )


def render(counts: dict[str, int], alarms: list[dict[str, Any]]) -> str:
    lines = [
        "failure classes: "
        + (", ".join(f"{name}={count}" for name, count in sorted(counts.items())) or "none"),
    ]
    for alarm in alarms:
        if alarm["reason"] == "new":
            lines.append(f"ALARM {alarm['class']}: new, {alarm['current']} row(s)")
        else:
            lines.append(
                f"ALARM {alarm['class']}: {alarm['previous']} -> {alarm['current']} "
                f"({alarm['ratio']}x)"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", required=True, type=Path, help="jobs-fetch-report.json")
    parser.add_argument("--history", type=Path, default=DEFAULT_HISTORY)
    parser.add_argument("--threshold", type=float, default=2.0)
    parser.add_argument("--minimum", type=int, default=3)
    parser.add_argument(
        "--no-record",
        action="store_true",
        help="compare against the history without writing a new entry",
    )
    parser.add_argument("--fail-on-alarm", action="store_true")
    args = parser.parse_args(argv)

    report = json.loads(args.current.read_text(encoding="utf-8"))
    counts = failure_class_counts(report)
    runs = load_history(args.history)
    previous = runs[-1].get("counts") if runs else None
    if not isinstance(previous, dict):
        # No earlier counts to compare against. Every class would be "new" and the
        # whole report would alarm, so record the baseline instead.
        previous = None
        print("baseline: no previous counts to compare; no alarms")
    alarms = compare_failure_class_counts(
        counts,
        previous,
        threshold=args.threshold,
        minimum=args.minimum,
    )
    print(render(counts, alarms))

    if not args.no_record:
        run_id = str(
            report.get("runId") or report.get("finishedAt") or report.get("startedAt") or ""
        )
        if not runs or not run_id or str(runs[-1].get("runId") or "") != run_id:
            runs.append({"runId": run_id, "counts": counts})
            save_history(args.history, runs)
            print(f"history: {args.history} ({len(runs)} run(s))")

    if alarms and args.fail_on_alarm:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
