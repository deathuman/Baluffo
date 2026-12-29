from __future__ import annotations

import json
from pathlib import Path

from tools.repo_health.import_cycles import main, measure_import_cycles


def _write(root: Path, rel: str, text: str) -> None:
    path = root / "src" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def test_type_checking_import_does_not_create_a_cycle(tmp_path: Path) -> None:
    _write(
        tmp_path,
        "pkg/a.py",
        "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    from src.pkg import b\n",
    )
    _write(tmp_path, "pkg/b.py", "from src.pkg import a\n")

    approved = measure_import_cycles(tmp_path / "src")
    raw = measure_import_cycles(tmp_path / "src", raw=True)

    assert approved.cycles == ()
    assert raw.cycles == (("src.pkg.a", "src.pkg.b"),)


def test_from_package_import_sub_resolves_to_submodule_not_parent(tmp_path: Path) -> None:
    _write(tmp_path, "pkg/__init__.py", "from src.pkg import a\n")
    _write(tmp_path, "pkg/a.py", "from src.pkg import b\n")
    _write(tmp_path, "pkg/b.py", "from src.pkg import a\n")

    approved = measure_import_cycles(tmp_path / "src")
    raw = measure_import_cycles(tmp_path / "src", raw=True)

    assert approved.cycles == (("src.pkg.a", "src.pkg.b"),)
    assert raw.cycles == (("src.pkg", "src.pkg.a", "src.pkg.b"),)


def test_function_local_import_counts_for_cycles_but_not_top_level_only(
    tmp_path: Path,
) -> None:
    _write(tmp_path, "pkg/a.py", "def f():\n    from src.pkg import b\n    return b\n")
    _write(tmp_path, "pkg/b.py", "from src.pkg import a\n")
    _write(tmp_path, "pkg/c.py", "from src.pkg import d\n")
    _write(tmp_path, "pkg/d.py", "from src.pkg import c\n")

    report = measure_import_cycles(tmp_path / "src")

    assert report.cycles == (
        ("src.pkg.a", "src.pkg.b"),
        ("src.pkg.c", "src.pkg.d"),
    )
    assert report.top_level_cycles == (("src.pkg.c", "src.pkg.d"),)


def test_cli_json_reports_the_approved_rule(tmp_path: Path, capsys) -> None:
    _write(tmp_path, "pkg/a.py", "from src.pkg import b\n")
    _write(tmp_path, "pkg/b.py", "from src.pkg import a\n")

    assert main(["--src-root", str(tmp_path / "src"), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)

    assert payload["rule"] == "approved"
    assert payload["cycleCount"] == 1
    assert payload["cycleSizes"] == [2]
    assert payload["topLevelCycleCount"] == 1
