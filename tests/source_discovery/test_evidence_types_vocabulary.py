"""Every evidence label a producer writes must survive the candidate merge.

``merge_candidate_streams`` drops a label it does not know, so a producer and the
vocabulary in ``config.EVIDENCE_TYPES`` have to agree. On the live host the merge
dropped ``seed_provider_url`` nine times in one run, which lost the fact that a
candidate's tenant was read from the seed's own URL.

The scan below reads the producer literals from the source itself, so a new label
fails here instead of disappearing from a run log.
"""

from __future__ import annotations

import ast
from pathlib import Path

from src.source_discovery import merge_candidate_streams
from src.source_discovery.config import EVIDENCE_TYPES_SET
from src.source_discovery.provider_patterns import build_pattern_candidates

_SRC_ROOT = Path(__file__).resolve().parents[2] / "src"
_EVIDENCE_KEYWORDS = {"evidence_types", "evidenceTypes"}
_EVIDENCE_LIST_NAMES = {"evidence_types", "row_evidence_types"}


def _string_list(node: ast.AST) -> list[str]:
    if not isinstance(node, (ast.List, ast.Tuple)):
        return []
    return [
        str(item.value)
        for item in node.elts
        if isinstance(item, ast.Constant) and isinstance(item.value, str)
    ]


def _module_evidence_literals(tree: ast.AST) -> list[str]:
    labels: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for keyword in node.keywords:
                if keyword.arg in _EVIDENCE_KEYWORDS:
                    labels.extend(_string_list(keyword.value))
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr in {"append", "extend"}
                and isinstance(func.value, ast.Name)
                and func.value.id in _EVIDENCE_LIST_NAMES
            ):
                if func.attr == "append":
                    arg = node.args[0] if node.args else None
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        labels.append(str(arg.value))
                else:
                    for arg in node.args:
                        labels.extend(_string_list(arg))
        elif isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values, strict=False):
                if not (isinstance(key, ast.Constant) and key.value in _EVIDENCE_KEYWORDS):
                    continue
                direct = _string_list(value)
                if direct:
                    labels.extend(direct)
                    continue
                # A wrapped value such as list(dict.fromkeys([...])) still names
                # labels; walk it and skip the field-name literals around them.
                labels.extend(
                    str(inner.value)
                    for inner in ast.walk(value)
                    if isinstance(inner, ast.Constant)
                    and isinstance(inner.value, str)
                    and inner.value not in _EVIDENCE_KEYWORDS
                )
    return labels


def _producer_literals() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in sorted(_SRC_ROOT.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        labels = _module_evidence_literals(tree)
        if labels:
            found[str(path.relative_to(_SRC_ROOT))] = labels
    return found


def test_producer_evidence_labels_are_all_accepted_by_the_merge() -> None:
    producers = _producer_literals()
    assert producers, "the producer scan found no evidence labels; the scan is broken"
    unknown = {
        module: sorted({label for label in labels if label not in EVIDENCE_TYPES_SET})
        for module, labels in producers.items()
    }
    unknown = {module: labels for module, labels in unknown.items() if labels}
    assert unknown == {}, (
        "these evidence labels are written by a producer but missing from "
        f"config.EVIDENCE_TYPES, so merge_candidate_streams drops them: {unknown}"
    )


def test_seed_provider_url_survives_the_merge() -> None:
    seed = {
        "studio": "Seed Studio",
        "careersUrl": "https://boards.greenhouse.io/seedstudio",
        "nlPriority": False,
    }
    rows = build_pattern_candidates([seed])
    assert rows, "the seed produced no pattern candidate"
    assert "seed_provider_url" in (rows[0].get("evidenceTypes") or [])

    merged = merge_candidate_streams([("provider_pattern", rows)])

    assert "seed_provider_url" in (merged[0].get("evidenceTypes") or [])
