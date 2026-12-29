"""Count import cycles in ``src/`` under the repository's approved graph rule.

The approved rule excludes ``TYPE_CHECKING`` imports and resolves ``from pkg import sub``
to the ``pkg.sub`` submodule when it exists, instead of also counting the parent package as
the dependency. Function-local imports still count. ``--raw`` restores the old raw graph
(TYPE_CHECKING included and parent-package plus submodule edges) for before/after
comparison. Top-level-only cycles are reported separately: those are cycles that remain
after removing every function-local lazy import.
"""

from __future__ import annotations

import argparse
import ast
import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SRC_ROOT = ROOT / "src"


@dataclass(frozen=True)
class ImportEdge:
    target: str
    local: bool


@dataclass(frozen=True)
class CycleReport:
    modules: int
    cycles: tuple[tuple[str, ...], ...]
    top_level_cycles: tuple[tuple[str, ...], ...]


def _is_type_checking(test: ast.expr) -> bool:
    if isinstance(test, ast.Name):
        return test.id == "TYPE_CHECKING"
    if isinstance(test, ast.Attribute):
        return test.attr == "TYPE_CHECKING"
    return False


class _ImportCollector(ast.NodeVisitor):
    def __init__(
        self,
        module: str,
        *,
        is_package: bool,
        raw: bool,
        known: set[str],
    ) -> None:
        self.current_package = module if is_package else module.rsplit(".", 1)[0]
        self.raw = raw
        self.known = known
        self.function_depth = 0
        self.edges: list[ImportEdge] = []

    def visit_If(self, node: ast.If) -> None:
        if not self.raw and _is_type_checking(node.test):
            for child in node.orelse:
                self.visit(child)
            return
        for child in node.body:
            self.visit(child)
        for child in node.orelse:
            self.visit(child)

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self.function_depth += 1
        self.generic_visit(node)
        self.function_depth -= 1

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self.function_depth += 1
        self.generic_visit(node)
        self.function_depth -= 1

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            self._add(alias.name)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        base = self._absolute_base(node)
        if not base:
            return
        if self.raw:
            self._add(base)
            for alias in node.names:
                if alias.name != "*":
                    self._add(f"{base}.{alias.name}")
            return
        if not node.names:
            self._add(base)
            return
        for alias in node.names:
            if alias.name == "*":
                self._add(base)
                continue
            submodule = f"{base}.{alias.name}"
            self._add(submodule if submodule in self.known else base)

    def _absolute_base(self, node: ast.ImportFrom) -> str:
        if node.level == 0:
            return node.module or ""
        parts = self.current_package.split(".")
        drop = node.level - 1
        if drop >= len(parts):
            return node.module or ""
        base_parts = parts[: len(parts) - drop]
        if node.module:
            base_parts.append(node.module)
        return ".".join(base_parts)

    def _add(self, target: str) -> None:
        self.edges.append(ImportEdge(target=target, local=self.function_depth > 0))


def _module_names(src_root: Path) -> dict[str, Path]:
    package_name = src_root.name
    by_module: dict[str, list[Path]] = {}
    for path in sorted(src_root.rglob("*.py")):
        if "__pycache__" in path.parts:
            continue
        rel = path.relative_to(src_root)
        parts = list(rel.with_suffix("").parts)
        if parts and parts[-1] == "__init__":
            parts = parts[:-1]
        module = ".".join([package_name, *parts])
        by_module.setdefault(module, []).append(path)
    resolved: dict[str, Path] = {}
    for module, paths in by_module.items():
        resolved[module] = next((path for path in paths if path.name == "__init__.py"), paths[0])
    return resolved


def _collect_graphs(
    modules: dict[str, Path], *, raw: bool
) -> tuple[dict[str, set[str]], dict[str, set[str]]]:
    known = set(modules)
    graph: dict[str, set[str]] = {module: set() for module in modules}
    top_level_graph: dict[str, set[str]] = {module: set() for module in modules}
    for module, path in modules.items():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        collector = _ImportCollector(
            module, is_package=path.name == "__init__.py", raw=raw, known=known
        )
        collector.visit(tree)
        for edge in collector.edges:
            if edge.target == module or edge.target not in known:
                continue
            graph[module].add(edge.target)
            if not edge.local:
                top_level_graph[module].add(edge.target)
    return graph, top_level_graph


def _strongly_connected_components(graph: dict[str, set[str]]) -> list[tuple[str, ...]]:
    index = 0
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    components: list[tuple[str, ...]] = []

    def strongconnect(node: str) -> None:
        nonlocal index
        indices[node] = index
        lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for neighbour in sorted(graph.get(node, ())):
            if neighbour not in indices:
                strongconnect(neighbour)
                lowlinks[node] = min(lowlinks[node], lowlinks[neighbour])
            elif neighbour in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[neighbour])
        if lowlinks[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1:
                components.append(tuple(sorted(component)))

    for node in sorted(graph):
        if node not in indices:
            strongconnect(node)
    components.sort(key=lambda component: (-len(component), component))
    return components


def measure_import_cycles(src_root: Path = DEFAULT_SRC_ROOT, *, raw: bool = False) -> CycleReport:
    modules = _module_names(src_root)
    graph, top_level_graph = _collect_graphs(modules, raw=raw)
    cycles = _strongly_connected_components(graph)
    top_level_cycles = () if raw else tuple(_strongly_connected_components(top_level_graph))
    return CycleReport(
        modules=len(modules),
        cycles=tuple(cycles),
        top_level_cycles=top_level_cycles,
    )


def _format_cycle(cycle: Iterable[str]) -> str:
    members = sorted(cycle)
    return f"{len(members)} modules: " + ", ".join(members)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src-root", type=Path, default=DEFAULT_SRC_ROOT)
    parser.add_argument(
        "--raw",
        action="store_true",
        help="include TYPE_CHECKING imports and parent-package plus submodule edges",
    )
    parser.add_argument("--json", action="store_true", help="emit JSON")
    args = parser.parse_args(argv)
    report = measure_import_cycles(args.src_root, raw=args.raw)
    if args.json:
        payload = {
            "rule": "raw" if args.raw else "approved",
            "modules": report.modules,
            "cycleCount": len(report.cycles),
            "cycleSizes": [len(cycle) for cycle in report.cycles],
            "cycles": [list(cycle) for cycle in report.cycles],
            "topLevelCycleCount": len(report.top_level_cycles),
            "topLevelCycles": [list(cycle) for cycle in report.top_level_cycles],
        }
        print(json.dumps(payload, indent=2))
        return 0
    label = "raw" if args.raw else "approved"
    print(f"import-cycle rule: {label}; modules scanned: {report.modules}")
    print(f"cycles: {len(report.cycles)}")
    for cycle in report.cycles:
        print(f"- {_format_cycle(cycle)}")
    if not args.raw:
        print(f"top-level-only cycles: {len(report.top_level_cycles)}")
        for cycle in report.top_level_cycles:
            print(f"- {_format_cycle(cycle)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
