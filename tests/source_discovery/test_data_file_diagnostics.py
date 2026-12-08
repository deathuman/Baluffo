"""Malformed discovery data files degrade loudly but keep their fallback.

Both loaders are deliberately forgiving so a bad data file cannot stop a run.
The defect was the silence: a malformed file was indistinguishable from a file
with no rows, so a broken registration file looked like an empty one. These pin
one stderr line per degradation and the unchanged fallback value.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

from src.source_discovery import config


def _curated_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "curated_coverage_boards.json"
    monkeypatch.setattr(config, "COVERAGE_BOARDS_PATH", path)
    return path


def _seed_path(tmp_path: Path, monkeypatch) -> Path:
    path = tmp_path / "discovery_seed_catalog.json"
    monkeypatch.setattr(config, "SEED_CATALOG_PATH", path)
    return path


def test_the_warning_helper_is_defined_before_the_import_time_load() -> None:
    """The module loads the curated file at import; the helper must be bound then.

    A malformed file took the import-time `STATIC_DISCOVERY_CANDIDATES +=` path
    into `_warn_data_file` before that name existed, turning the documented
    fallback into a NameError. Ordering is the whole contract here.
    """
    tree = ast.parse(Path(config.__file__).read_text(encoding="utf-8"))
    helper_line = next(
        node.lineno
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_warn_data_file"
    )
    import_time_load = next(
        node.lineno
        for node in tree.body
        if isinstance(node, ast.AugAssign)
        and any(
            isinstance(call, ast.Call)
            and getattr(call.func, "id", "") == "load_curated_coverage_boards"
            for call in ast.walk(node.value)
        )
    )

    assert helper_line < import_time_load


def test_a_malformed_curated_boards_file_warns_and_returns_empty(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    path = _curated_path(tmp_path, monkeypatch)
    path.write_text("{not json", encoding="utf-8")

    assert config.load_curated_coverage_boards() == []

    err = capsys.readouterr().err
    assert "curated_coverage_boards.json" in err
    assert "built-in fallback" in err


def test_a_non_list_curated_boards_payload_warns_and_returns_empty(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    path = _curated_path(tmp_path, monkeypatch)
    path.write_text(json.dumps({"boards": []}), encoding="utf-8")

    assert config.load_curated_coverage_boards() == []
    assert "payload is not a list" in capsys.readouterr().err


def test_a_valid_curated_boards_file_stays_quiet(tmp_path: Path, monkeypatch, capsys) -> None:
    path = _curated_path(tmp_path, monkeypatch)
    path.write_text(
        json.dumps([{"adapter": "greenhouse", "studio": "Example", "company_id": "x"}]),
        encoding="utf-8",
    )

    rows = config.load_curated_coverage_boards()

    assert [row["studio"] for row in rows] == ["Example"]
    assert capsys.readouterr().err == ""


def test_a_malformed_seed_catalog_warns_and_falls_back(tmp_path: Path, monkeypatch, capsys) -> None:
    path = _seed_path(tmp_path, monkeypatch)
    path.write_text("{not json", encoding="utf-8")

    assert config.load_studio_seeds() == list(config.DEFAULT_STUDIO_SEEDS)
    err = capsys.readouterr().err
    assert "discovery_seed_catalog.json" in err
    assert "built-in fallback" in err


def test_an_empty_seed_catalog_warns_and_falls_back(tmp_path: Path, monkeypatch, capsys) -> None:
    path = _seed_path(tmp_path, monkeypatch)
    path.write_text("[]", encoding="utf-8")

    assert config.load_studio_seeds() == list(config.DEFAULT_STUDIO_SEEDS)
    assert "payload has no seed rows" in capsys.readouterr().err


def test_a_valid_seed_catalog_stays_quiet(tmp_path: Path, monkeypatch, capsys) -> None:
    path = _seed_path(tmp_path, monkeypatch)
    path.write_text(json.dumps([{"studio": "Example"}]), encoding="utf-8")

    assert config.load_studio_seeds() == [{"studio": "Example"}]
    assert capsys.readouterr().err == ""
