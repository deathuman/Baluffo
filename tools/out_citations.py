"""Index every `_out` path cited by tracked docs and `.state` notes.

`tools/out_retention.py` owns the CLI and the retention manifest. This module
owns citation extraction, the index schema, and the index file. The shared
`ManifestError`, `OUT_ROOT`, `path_segments`, and `canonical_relative` live
here so both modules use one path vocabulary.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path
from typing import Any

INDEX_SCHEMA_VERSION = 1
DEFAULT_INDEX = Path("tools/out-references.json")
OUT_ROOT = "_out"
_CITATION_RE = re.compile(r"(?<![\w.-])_out/+(?:[A-Za-z0-9._-]+(?:/+[A-Za-z0-9._-]+)*)?")
_PLACEHOLDER = "<{*$"
_PLACEHOLDER_AFTER_SLASH = tuple("/" + char for char in _PLACEHOLDER)


class ManifestError(RuntimeError):
    """A citation, manifest, or index cannot be used safely."""


def path_segments(value: str) -> list[str]:
    """Split on `/`, dropping empty segments so `//` and trailing slashes normalize."""
    return [part for part in value.split("/") if part]


def canonical_relative(value: str, field: str) -> str:
    """Normalize separators and dot segments before any path matching."""
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(f"{field} must be a non-empty relative path")
    text = value.replace("\\", "/")
    if text.startswith("/") or ":" in text:
        raise ManifestError(f"{field} must be a relative path inside the repo: {value!r}")
    parts: list[str] = []
    for part in text.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            raise ManifestError(f"{field} must stay inside its tree: {value!r}")
        parts.append(part)
    if not parts:
        raise ManifestError(f"{field} must name a path: {value!r}")
    return "/".join(parts) + ("/" if text.endswith("/") else "")


def _source_files(root: Path) -> list[str]:
    """Tracked files under docs/, other tracked Markdown, and `.state` notes."""
    try:
        result = subprocess.run(
            ["git", "ls-files", "-z", "--", "docs", "*.md"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as exc:
        detail = exc.stderr.strip() if exc.stderr else f"git exited {exc.returncode}"
        raise ManifestError(f"cannot list tracked docs: {detail}") from exc
    except OSError as exc:
        raise ManifestError(f"cannot run git: {exc}") from exc
    state_root = root / ".state"
    if not state_root.is_dir():
        raise ManifestError(
            "the .state directory is required so its citations are not silently dropped; "
            "restore it or run index where the notes live"
        )
    tracked = [path for path in result.stdout.split("\0") if path]
    notes = [path.relative_to(root).as_posix() for path in sorted(state_root.rglob("*.md"))]
    return list(dict.fromkeys(tracked + notes))


def _placeholder(line: str, end: int) -> bool:
    return (end < len(line) and line[end] in _PLACEHOLDER) or (
        line[end : end + 2] in _PLACEHOLDER_AFTER_SLASH
    )


def extract_citations(text: str) -> list[tuple[str, int, bool]]:
    """Return `(_out/path, line, placeholder_prefix)` citations, rejecting escapes."""
    found: list[tuple[str, int, bool]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        for match in _CITATION_RE.finditer(line):
            segments = path_segments(match.group(0))[1:]
            placeholder = _placeholder(line, match.end())
            ellipsis = next(
                (i for i, part in enumerate(segments) if len(part) >= 3 and set(part) == {"."}),
                None,
            )
            if ellipsis is not None:
                segments = segments[:ellipsis]
                placeholder = True
            else:
                segments = path_segments(match.group(0).rstrip("."))[1:]
            if not segments:
                continue
            path = canonical_relative("/".join([OUT_ROOT, *segments]), "citation")
            if path == OUT_ROOT:
                continue
            found.append((path, line_number, placeholder))
    return found


def build_index(root: Path) -> dict[str, Any]:
    """Scan tracked docs and `.state` files into a deterministic reference index."""
    references: dict[str, set[tuple[str, int]]] = {}
    placeholders: set[str] = set()
    sources = _source_files(root)
    for source in sources:
        try:
            raw = (root / source).read_bytes()
        except OSError as exc:
            raise ManifestError(f"cannot read citation source {source}: {exc}") from exc
        if b"\0" in raw:
            continue
        text = raw.decode("utf-8", errors="replace")
        for path, line_number, placeholder in extract_citations(text):
            references.setdefault(path, set()).add((source, line_number))
            if placeholder:
                placeholders.add(path)

    indexed: dict[str, Any] = {}
    citation_count = 0
    for path in sorted(references):
        citations = [
            {"source": source, "line": line_number}
            for source, line_number in sorted(references[path])
        ]
        citation_count += len(citations)
        target = root / path
        indexed[path] = {
            "kind": "directory" if target.is_dir() else "file" if target.is_file() else "absent",
            "exists": target.exists(),
            "placeholder": path in placeholders,
            "citations": citations,
        }
    return {
        "schemaVersion": INDEX_SCHEMA_VERSION,
        "sourceCount": len(sources),
        "referenceCount": len(indexed),
        "citationCount": citation_count,
        "references": indexed,
    }


def write_index(path: Path, index: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(index, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def load_index(path: Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or data.get("schemaVersion") != INDEX_SCHEMA_VERSION:
        raise ManifestError(f"unsupported reference index schema in {path}")
    if not isinstance(data.get("references"), dict):
        raise ManifestError(f"reference index has no references map: {path}")
    return data
