from __future__ import annotations

from pathlib import Path

from src import storage_metrics


def reset_storage_metrics(*, data_dir: Path | str | None = None, remove_file: bool = False) -> None:
    with storage_metrics._LOCK:
        storage_metrics._EVENTS.clear()
        storage_metrics._EVENT_COUNTER = 0
    if remove_file:
        try:
            storage_metrics._metrics_path(data_dir).unlink()
        except OSError:
            pass
