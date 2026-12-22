from pathlib import Path

from src.bridge.job_availability_service import JobAvailabilityService


class _Recorder:
    def __init__(self) -> None:
        self.started: list[dict[str, object]] = []

    def start_run(self, **kwargs: object) -> dict[str, object]:
        self.started.append(kwargs)
        return {}


def test_sweep_activity_links_to_its_pipeline_parent(tmp_path: Path) -> None:
    recorder = _Recorder()
    service = JobAvailabilityService(
        data_dir=tmp_path,
        local_store_factory=lambda: None,
        validator=object(),
        task_lifecycle=recorder,
    )
    counts = service._sweep_counts(100, 10, 2, 90)

    service._start_sweep_activity(
        "sweep_child_1",
        started_at="2026-12-22T10:00:00+00:00",
        counts=counts,
        pipeline_run_id="pipeline_1",
        mode="enforced",
    )

    assert len(recorder.started) == 1
    call = recorder.started[0]
    assert call["run_id"] == "sweep_child_1"
    assert call["task_type"] == "availability_sweep"
    assert call["parent_run_id"] == "pipeline_1"
    assert call["parent_task_type"] == "pipeline"
