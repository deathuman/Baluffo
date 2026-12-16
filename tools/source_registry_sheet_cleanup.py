#!/usr/bin/env python3
"""CLI for the shared dead-sheet metadata cleanup and verified URL repair.

The cleanup logic lives in ``src.bridge.source_registry_sheet_cleanup`` so the
admin bridge route ``POST /registry/sheet-cleanup`` and this offline tool run
the same plan, backup, write, verification, and restore path.

Safety contract:
- Dry run by default; ``--apply`` is required to write.
- ``--apply`` requires exact expected active/pending sheet-row counts.
- The write is backed up first and restored on any save or verification error.
- Every row keeps its id, bucket, status and (unless a verified URL fix applies)
  its URLs. A second run is a no-op.

Use it with the app stopped. The tool writes only when the configured storage
authority is JSON (the current Baluffo container authority).

Usage::

    # inspect the plan and count the selected rows
    python tools/source_registry_sheet_cleanup.py --data-dir /data

    # apply only after the dry-run counts match the expected counts
    python tools/source_registry_sheet_cleanup.py --data-dir /data --apply \
        --expect-active-sheet-rows <dry-run sheetRows.active> \
        --expect-pending-sheet-rows <dry-run sheetRows.pending>
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.bridge.source_registry_sheet_cleanup import cleanup_sheet_metadata  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument(
        "--expect-active-sheet-rows",
        type=int,
        default=None,
        help="required with --apply: exact number of active dead-sheet rows",
    )
    parser.add_argument(
        "--expect-pending-sheet-rows",
        type=int,
        default=None,
        help="required with --apply: exact number of pending dead-sheet rows",
    )
    parser.add_argument("--apply", action="store_true", help="write the cleaned registry")
    args = parser.parse_args(argv)
    status, receipt = cleanup_sheet_metadata(
        args.data_dir,
        apply=args.apply,
        expect_active_sheet_rows=args.expect_active_sheet_rows,
        expect_pending_sheet_rows=args.expect_pending_sheet_rows,
    )
    print(json.dumps(receipt, indent=2, ensure_ascii=False))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
