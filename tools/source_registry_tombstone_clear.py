#!/usr/bin/env python3
"""Clear named source-registry tombstones through ``RegistryService``.

A tombstone is the normal record of a deleted source. The admin API has no
route that clears one, so a board deleted by mistake stays blocked. This tool
is the offline, auditable path: it reads the tombstones through the same
service the app uses, writes the remaining records through
``RegistryService.save_tombstones`` (which publishes a new SQLite generation
and the JSON export), and verifies the result through a fresh read.

It clears only the named tombstones. It does not restore the deleted row and it
does not change any active, pending or rejected row. Use it with the app
stopped, then re-add the board through the normal source review route.

Usage::

    python tools/source_registry_tombstone_clear.py \\
        --data-dir /data \\
        --source-id ashby:api_url:https://api.ashbyhq.com/posting-api/job-board/weekend

    # add --apply to write; without it the tool prints the would-be receipt
    python tools/source_registry_tombstone_clear.py --data-dir /data \\
        --source-id ashby:api_url:... --apply
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bridge.registry_service import RegistryPaths, RegistryService  # noqa: E402
from src.bridge.source_check_api import (  # noqa: E402
    normalize_manual_static_studio_fields,
)
from src.bridge.source_helpers import infer_studio_name_from_host  # noqa: E402
from src.jobs.common.registry_defaults import (  # noqa: E402
    DEFAULT_STUDIO_SOURCE_REGISTRY,
)
from src.source_registry_identity import normalize_source_url  # noqa: E402
from src.storage.source_registry_runtime import (  # noqa: E402
    source_registry_tombstone_hash,
)

LEDGER = "source-registry-tombstones.json"
BACKUP_PREFIX = "source-registry-tombstone-backup-"


def _paths(data_dir: Path) -> RegistryPaths:
    return RegistryPaths(
        active=data_dir / "source-registry-active.json",
        pending=data_dir / "source-registry-pending.json",
        rejected=data_dir / "source-registry-rejected.json",
    )


def _build_service(data_dir: Path) -> RegistryService:
    return RegistryService(
        paths=_paths(data_dir),
        default_active=[dict(row) for row in DEFAULT_STUDIO_SOURCE_REGISTRY],
        normalize_manual_static=lambda row: normalize_manual_static_studio_fields(
            row,
            normalize_source_url=normalize_source_url,
            infer_studio_name_from_host=infer_studio_name_from_host,
        ),
    )


def _ledger_files(data_dir: Path) -> list[Path]:
    base = data_dir / LEDGER
    candidates = [base, Path(str(base) + ".gz"), base.with_suffix(".jsonl")]
    return [path for path in candidates if path.exists()]


def _backup_ledger(data_dir: Path, files: list[Path]) -> tuple[Path, dict[str, bytes]]:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    backup_dir = data_dir / f"{BACKUP_PREFIX}{stamp}-{os.getpid()}"
    backup_dir.mkdir(parents=True, exist_ok=False)
    for path in files:
        shutil.copy2(path, backup_dir / path.name)
    return backup_dir, {path.name: path.read_bytes() for path in files}


def _restore_ledger(data_dir: Path, before: dict[str, bytes]) -> None:
    for name, content in before.items():
        (data_dir / name).write_bytes(content)
    for path in _ledger_files(data_dir):
        if path.name not in before:
            path.unlink()


def _receipt(
    *,
    data_dir: Path,
    authority: str,
    source_ids: list[str],
    was_present: list[str],
    before: dict[str, dict[str, Any]],
    after: dict[str, dict[str, Any]],
    applied: bool,
    changed: bool,
    backup_dir: Path | None,
) -> dict[str, Any]:
    return {
        "ok": True,
        "applied": applied,
        "changed": changed,
        "wouldChange": bool(was_present) and not applied,
        "dataDir": str(data_dir),
        "authority": authority,
        "sourceIds": source_ids,
        "wasPresent": was_present,
        "tombstonesBefore": len(before),
        "tombstonesAfter": len(after),
        "tombstoneHashBefore": source_registry_tombstone_hash(before),
        "tombstoneHashAfter": source_registry_tombstone_hash(after),
        "remainingIds": sorted(after),
        "backupDir": str(backup_dir) if backup_dir else None,
    }


def clear_tombstones(
    data_dir: Path, source_ids: list[str], *, apply: bool
) -> tuple[int, dict[str, Any]]:
    data_dir = Path(data_dir).expanduser().resolve()
    requested = [
        str(source_id).strip().lower() for source_id in source_ids if str(source_id).strip()
    ]
    if not data_dir.is_dir():
        return 2, {"ok": False, "error": f"data dir does not exist: {data_dir}"}
    if not requested:
        return 2, {"ok": False, "error": "at least one --source-id is required"}

    service = _build_service(data_dir)
    try:
        authority = service._authority_mode()
        before = service.load_tombstones()
    except Exception as exc:  # noqa: BLE001 - the receipt must name the failure
        return 1, {"ok": False, "error": f"cannot read tombstones: {exc}"}

    was_present = [source_id for source_id in requested if source_id in before]
    after = {key: value for key, value in before.items() if key not in requested}
    if not was_present:
        receipt = _receipt(
            data_dir=data_dir,
            authority=authority,
            source_ids=requested,
            was_present=[],
            before=before,
            after=before,
            applied=apply,
            changed=False,
            backup_dir=None,
        )
        return 0, receipt
    if not apply:
        receipt = _receipt(
            data_dir=data_dir,
            authority=authority,
            source_ids=requested,
            was_present=was_present,
            before=before,
            after=after,
            applied=False,
            changed=False,
            backup_dir=None,
        )
        return 0, receipt

    backup_dir, before_files = _backup_ledger(data_dir, _ledger_files(data_dir))
    try:
        saved = service.save_tombstones(after)
        verified = service.load_tombstones()
    except Exception as exc:  # noqa: BLE001 - restore and report the failure
        _restore_ledger(data_dir, before_files)
        return 1, {"ok": False, "error": f"cannot save tombstones: {exc}"}

    problems: list[str] = []
    if any(source_id in verified for source_id in requested):
        problems.append("a requested tombstone is still present after save")
    if verified != saved:
        problems.append("the saved tombstones do not match the read-back")
    if len(verified) != len(before) - len(was_present):
        problems.append(f"tombstone count {len(verified)} != {len(before)} - {len(was_present)}")
    if problems:
        _restore_ledger(data_dir, before_files)
        return 1, {"ok": False, "error": "; ".join(problems), "backupDir": str(backup_dir)}

    receipt = _receipt(
        data_dir=data_dir,
        authority=authority,
        source_ids=requested,
        was_present=was_present,
        before=before,
        after=verified,
        applied=True,
        changed=True,
        backup_dir=backup_dir,
    )
    return 0, receipt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument(
        "--source-id",
        action="append",
        required=True,
        help="tombstone source id to clear; repeat for more than one",
    )
    parser.add_argument("--apply", action="store_true", help="write the cleared ledger")
    args = parser.parse_args(argv)

    status, receipt = clear_tombstones(args.data_dir, args.source_id, apply=args.apply)
    print(json.dumps(receipt, indent=2, ensure_ascii=False))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
