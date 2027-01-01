from __future__ import annotations

import pytest

from tools.out_citations import extract_citations


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (r"`_OUT\tree\file.md --flag`", "_out/tree/file.md"),
        ("`_out/My Tree/報告.md`", "_out/My Tree/報告.md"),
        ("cp '_out/My Tree/file.md' /tmp/x", "_out/My Tree/file.md"),
        ("`_out/My Tree/My Notes/`", "_out/My Tree/My Notes"),
        (r'`python x --out "_out/My Tree/file.md"`', "_out/My Tree/file.md"),
    ],
)
def test_extract_citations_normalizes_case_separators_spaces_and_unicode(
    text: str, expected: str
) -> None:
    assert extract_citations(text) == [(expected, 1, False)]


def test_extract_citations_does_not_absorb_prose_into_a_spaced_path() -> None:
    assert extract_citations("`_out/My Tree/file.md is evidence`") == []
    assert extract_citations("`_out/My Tree/My Notes are here`") == []
    assert extract_citations("`_out/tree/data.json is in out/`") == []
    assert extract_citations("`_out/My Tree/My Notes are here/`") == []


def test_extract_citations_keeps_a_worktree_target_without_its_commit() -> None:
    assert extract_citations("git worktree add _out/baseline-wt 9b8901f8") == [
        ("_out/baseline-wt", 1, False)
    ]


@pytest.mark.parametrize(
    ("command", "expected"),
    [
        (
            r"python scripts\jobs_yield_gate.py dead-source-decisions "
            r"_out\jobs-adapter-dead-source-evidence-20260429\pass-1 "
            r"_out\jobs-adapter-dead-source-evidence-20260429\pass-2 "
            r"--candidates _out\jobs-adapter-dead-source-evidence-20260429\candidates.json",
            [
                ("_out/jobs-adapter-dead-source-evidence-20260429/pass-1", False),
                ("_out/jobs-adapter-dead-source-evidence-20260429/pass-2", False),
                ("_out/jobs-adapter-dead-source-evidence-20260429/candidates.json", False),
            ],
        ),
        (
            "python scripts/jobs_artifact_quality_gate.py --input-csv "
            "_out/latest/build/portable/ship/data/jobs-unified.csv --report-json "
            "_out/latest/build/portable/ship/data/jobs-fetch-report.json",
            [
                ("_out/latest/build/portable/ship/data/jobs-unified.csv", False),
                ("_out/latest/build/portable/ship/data/jobs-fetch-report.json", False),
            ],
        ),
        (
            "python x _out/tree/data input.csv",
            [("_out/tree/data", False)],
        ),
        (
            "python x _out/tree/data pass-1",
            [("_out/tree/data", False)],
        ),
        (
            "python x _out/tree/data/ input.csv",
            [("_out/tree/data", False)],
        ),
        (
            "python x _out/tree/data.json out/",
            [("_out/tree/data.json", False)],
        ),
        (
            "cp _out/tree/data.json dest/",
            [("_out/tree/data.json", False)],
        ),
        (
            "python x _out/tree/data out/",
            [("_out/tree/data", False)],
        ),
        (
            "python x _out/tree/data/ out/",
            [("_out/tree/data", False)],
        ),
        (
            "python tools/measurements/corpus/replay_check.py "
            "_out/perf-runs/rejected/corpus-subset-20261010-170723 "
            "--out _out/perf-runs/binding-check-<stamp> --samples 1",
            [
                ("_out/perf-runs/rejected/corpus-subset-20261010-170723", False),
                ("_out/perf-runs/binding-check-", True),
            ],
        ),
    ],
)
def test_extract_citations_keeps_command_paths(
    command: str, expected: list[tuple[str, bool]]
) -> None:
    assert [(path, placeholder) for path, _, placeholder in extract_citations(command)] == expected
