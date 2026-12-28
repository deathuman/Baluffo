"""Shared JSON file IO helpers.

AI boundary owns: gzip-aware JSON file read/write helpers and atomic text serialization boundaries.
AI boundary implement in: this file for low-level JSON IO only; callers own metrics and domain validation.
AI boundary search before contracts: pipeline storage callers, shared json-shape helpers, and storage metrics boundaries.
AI boundary verify: `npm run lint:repo-guardrails` plus focused JSON IO/storage tests.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import os
import re
import shutil
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

PIPELINE_GZIP_JSON_NAMES = {
    "jobs-lifecycle-state.json",
    "jobs-source-state.json",
    "jobs-unified-light.json",
    "jobs-unified.json",
}

_PIPELINE_GZIP_ARCHIVE_NAME = re.compile(r"^jobs-lifecycle-archive-\d{4}\.json$")
JsonWriteCallback = Callable[..., None]


def is_gzip_backed_json_name(name: str) -> bool:
    base_name = str(name or "").removesuffix(".gz")
    return base_name in PIPELINE_GZIP_JSON_NAMES or bool(
        _PIPELINE_GZIP_ARCHIVE_NAME.fullmatch(base_name)
    )


def _json_candidates(path: Path) -> list[Path]:
    path = Path(path)
    if not is_gzip_backed_json_name(path.name):
        return [path]
    if path.suffix == ".gz":
        return [path, path.with_suffix("")]
    return [path.with_name(path.name + ".gz"), path]


def gzip_backed_json_storage_path(path: Path) -> Path:
    path = Path(path)
    if path.suffix == ".gz" or not is_gzip_backed_json_name(path.name):
        return path
    return path.with_name(path.name + ".gz")


def atomic_temp_path(target: Path) -> Path:
    """Return a unique temp path beside ``target`` for an atomic replace."""
    path = Path(target)
    suffix = f".{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex}.tmp"
    return path.with_name(f"{path.name}{suffix}")


def write_text_atomic(path: Path, text: str) -> None:
    """Write text through a temp file with bounded retries on replace contention."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = atomic_temp_path(path)
    tmp.write_text(text, encoding="utf-8")
    try:
        for attempt in range(6):
            try:
                os.replace(tmp, path)
                return
            except PermissionError:
                if attempt >= 5:
                    raise
                time.sleep(0.03 * (attempt + 1))
    finally:
        if tmp.exists():
            with contextlib.suppress(OSError):
                tmp.unlink()


def existing_json_candidate(path: Path) -> Path | None:
    for candidate in _json_candidates(Path(path)):
        if candidate.exists():
            return candidate
    return None


def _read_json_path(path: Path) -> Any:
    if path.suffix == ".gz":
        with gzip.open(path, mode="rt", encoding="utf-8") as handle:
            return json.load(handle)
    return json.loads(path.read_text(encoding="utf-8"))


def read_json_text(path: Path) -> str:
    if path.suffix == ".gz":
        with gzip.open(path, mode="rt", encoding="utf-8") as handle:
            return handle.read()
    return Path(path).read_text(encoding="utf-8")


def write_json_text(
    path: Path,
    text: str,
    *,
    on_write: JsonWriteCallback | None = None,
) -> Path:
    target = gzip_backed_json_storage_path(Path(path))
    target.parent.mkdir(parents=True, exist_ok=True)
    write_started_at = time.perf_counter()
    if target.suffix == ".gz":
        with gzip.open(target, mode="wt", encoding="utf-8") as handle:
            handle.write(text)
    else:
        target.write_text(text, encoding="utf-8")
    if on_write is not None:
        on_write(path=path, target=target, text=text, write_started_at=write_started_at)
    return target


def copy_json_file_to_storage(
    source: Path,
    target: Path,
    *,
    on_write: JsonWriteCallback | None = None,
) -> Path:
    source = Path(source)
    resolved_target = gzip_backed_json_storage_path(Path(target))
    resolved_target.parent.mkdir(parents=True, exist_ok=True)
    if source.suffix == resolved_target.suffix:
        shutil.copy2(source, resolved_target)
        return resolved_target
    write_json_text(resolved_target, read_json_text(source), on_write=on_write)
    return resolved_target


def read_json(path: Path, fallback: Any) -> Any:
    try:
        for candidate in _json_candidates(Path(path)):
            if candidate.exists():
                return _read_json_path(candidate)
        return fallback
    except (OSError, json.JSONDecodeError):
        return fallback


def read_json_object(
    path: Path,
    fallback: dict[str, Any] | None = None,
) -> dict[str, Any]:
    payload = read_json(path, dict(fallback or {}))
    return payload if isinstance(payload, dict) else dict(fallback or {})


def read_json_object_rows(path: Path) -> list[dict[str, Any]]:
    """Return the JSON array at ``path`` as dict rows, or ``[]`` when unusable.

    Missing/unreadable files, malformed JSON, and non-array payloads all collapse
    to an empty list; non-dict rows inside the array are skipped.
    """
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(payload, list):
        return []
    return [dict(row) for row in payload if isinstance(row, dict)]


_TAIL_BLOCK_SIZE = 64 * 1024


def read_jsonl_rows_tail(path: Path, limit: int = 200) -> list[dict[str, Any]]:
    """Return up to ``limit`` trailing JSON-object rows of a newline JSON file.

    Reads backward from the end of the file in bounded blocks so callers only
    pay for the rows they receive instead of the whole file. A ``limit`` of
    zero or less returns every row. Missing/unreadable files return ``[]``;
    blank, malformed, and non-object lines are skipped exactly as a full-file
    scan would.
    """
    path = Path(path)
    try:
        size = path.stat().st_size
    except OSError:
        return []
    if size <= 0:
        return []
    if limit <= 0:
        try:
            with path.open("rb") as handle:
                return _valid_json_object_lines(handle.read())
        except OSError:
            return []
    max_rows = max(1, int(limit))

    window = b""
    position = size
    try:
        with path.open("rb") as handle:
            while position > 0 and window.count(b"\n") <= max_rows:
                take = min(_TAIL_BLOCK_SIZE, position)
                position -= take
                handle.seek(position)
                window = handle.read(take) + window
            if position == 0:
                starts_clean = True
            else:
                handle.seek(position - 1)
                starts_clean = handle.read(1) == b"\n"
            if not starts_clean and b"\n" in window:
                window = window.split(b"\n", 1)[1]
            rows = _valid_json_object_lines(window)
            if position > 0 and len(rows) < max_rows:
                handle.seek(0)
                rows = _valid_json_object_lines(handle.read())
    except OSError:
        return []
    return rows[-max_rows:]


def _valid_json_object_lines(payload: bytes) -> list[dict[str, Any]]:
    """Parse newline-delimited JSON objects out of ``payload``, skipping the rest."""
    rows: list[dict[str, Any]] = []
    for raw_line in payload.split(b"\n"):
        line = raw_line.strip()
        if not line:
            continue
        try:
            parsed = json.loads(line.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            rows.append(parsed)
    return rows


def json_dumps(value: Any) -> str:
    """Serialize a JSON payload deterministically (sorted keys, compact, UTF-8).

    Canonical storage serializer. ``ensure_ascii=False`` keeps non-ASCII as raw
    UTF-8 bytes; ``json.loads`` round-trips identically, so read-back of rows
    previously written with escaped ``\\uXXXX`` output is safe.
    """
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def loads_object(value: Any, fallback: dict[str, Any] | None = None) -> dict[str, Any]:
    """Parse an in-memory JSON string into a dict, with a fallback.

    Counterpart to ``read_json_object`` (which is Path-based and gzip-aware);
    this parses a SQLite column or other in-memory string value.
    """
    try:
        loaded = json.loads(str(value or "{}"))
    except (json.JSONDecodeError, TypeError, ValueError):
        return dict(fallback or {})
    return loaded if isinstance(loaded, dict) else dict(fallback or {})
