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
_CITATION_ROOT = r"(?i:_out)"
_SEGMENT = r"[\w.-]+"
_SPACED_SEGMENT = rf"{_SEGMENT}(?: +{_SEGMENT})*"
_CITATION_PREFIX = rf"(?<![\w.-]){_CITATION_ROOT}/+"
_SPACED_CITATION_RE = re.compile(
    rf"{_CITATION_PREFIX}(?:{_SPACED_SEGMENT}(?:/+{_SPACED_SEGMENT})*)?/*"
)
_BARE_CITATION_RE = re.compile(rf"{_CITATION_PREFIX}(?:{_SEGMENT}(?:/+{_SEGMENT})*)?/*(?![\w./-])")
_QUOTED_SPAN_RE = re.compile(r"`([^`\n]*)`|\"([^\"\n]*)\"|(?<![\w])'([^'\n]*)'(?![\w])")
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


def _canonical_citation(raw: str, placeholder: bool) -> tuple[str, bool] | None:
    """Normalize one matched citation's root, keeping its spaced/Unicode segments."""
    normalized = OUT_ROOT + raw[4:]
    segments = path_segments(normalized)[1:]
    ellipsis = next(
        (i for i, part in enumerate(segments) if len(part) >= 3 and set(part) == {"."}),
        None,
    )
    if ellipsis is not None:
        segments = segments[:ellipsis]
        placeholder = True
    else:
        segments = path_segments(normalized.rstrip("."))[1:]
    if not segments:
        return None
    path = canonical_relative("/".join([OUT_ROOT, *segments]), "citation")
    if path == OUT_ROOT:
        return None
    return path, placeholder


def _spaced_path_ok(raw: str) -> bool:
    """One citation root, no command flags, and no prose after an extension.

    An extensionless final segment with spaces needs a trailing slash and at
    most two words; longer phrases are prose, not a path.
    """
    if len(re.findall(rf"(?<![\w.-]){_CITATION_ROOT}(?=/)", raw)) != 1:
        return False
    if any(token.startswith("-") for token in raw.split(" ")[1:] if token):
        return False
    final_tokens = raw.rstrip("/").rsplit("/", 1)[-1].split(" ")
    if any("." in token for token in final_tokens[:-1]):
        return False
    if len(final_tokens) == 1 or "." in final_tokens[-1]:
        return True
    return raw.endswith("/") and len(final_tokens) <= 2


def _bare_citations(text: str, base: int = 0) -> list[tuple[int, str, bool]]:
    """Bare paths are token-safe; paths with spaces must be quoted."""
    found: list[tuple[int, str, bool]] = []
    for match in _BARE_CITATION_RE.finditer(text):
        found.append((base + match.start(), match.group(0), _placeholder(text, match.end())))
    return found


def _quoted_spans(text: str) -> list[tuple[int, str]]:
    """Every backtick-, double-, or single-quoted span with its content offset."""
    spans: list[tuple[int, str]] = []
    for span in _QUOTED_SPAN_RE.finditer(text):
        group = next(index for index in (1, 2, 3) if span.group(index) is not None)
        spans.append((span.start(group), span.group(group)))
    return spans


def _mask_quotes(text: str) -> str:
    return _QUOTED_SPAN_RE.sub(lambda span: " " * len(span.group(0)), text)


def _quoted_match(content: str) -> tuple[int, re.Match[str]] | None:
    """A quoted match only earns spaces when the quote is one path, not a command."""
    text = content.strip()
    if not text:
        return None
    offset = len(content) - len(content.lstrip())
    candidate = text.rstrip(",;:!?")
    if " " in candidate and not _spaced_path_ok(candidate):
        return None
    match = _SPACED_CITATION_RE.match(candidate)
    if match is None:
        return None
    remainder = candidate[match.end() :]
    placeholder = remainder.startswith("/") and remainder[1:2] in _PLACEHOLDER
    if remainder and not placeholder and remainder.strip("/"):
        return None
    return offset, match


def _span_citations(content: str, base: int) -> list[tuple[int, str, bool]]:
    """Citations inside one quoted span, including paths in nested quotes."""
    exact = _quoted_match(content)
    if exact is not None:
        offset, match = exact
        end = offset + match.end()
        return [(base + offset + match.start(), match.group(0), _placeholder(content, end))]
    prose = content.strip()
    if (
        prose.lower().startswith(f"{OUT_ROOT}/")
        and " " in prose
        and " --" not in prose
        and not _spaced_path_ok(prose)
    ):
        return []

    found: list[tuple[int, str, bool]] = []
    for start, inner in _quoted_spans(content):
        found.extend(_span_citations(inner, base + start))
    found.extend(_bare_citations(_mask_quotes(content), base))
    return found


def _line_citations(line: str) -> list[tuple[str, bool]]:
    """Extract citations from one normalized line, allowing spaces in quoted paths."""
    normalized = line.replace("\\", "/")
    found: dict[int, tuple[str, str, bool]] = {}

    def add(position: int, raw: str, placeholder: bool) -> None:
        citation = _canonical_citation(raw, placeholder)
        if citation is None:
            return
        previous = found.get(position)
        if previous is None or len(raw) > len(previous[0]):
            found[position] = (raw, *citation)

    for start, content in _quoted_spans(normalized):
        for position, raw, placeholder in _span_citations(content, start):
            add(position, raw, placeholder)

    for position, raw, placeholder in _bare_citations(_mask_quotes(normalized)):
        add(position, raw, placeholder)

    return [(path, placeholder) for _, (_, path, placeholder) in sorted(found.items())]


def extract_citations(text: str) -> list[tuple[str, int, bool]]:
    """Return normalized `(_out/path, line, placeholder_prefix)` citations."""
    found: list[tuple[str, int, bool]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        found.extend(
            (path, line_number, placeholder) for path, placeholder in _line_citations(line)
        )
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
