from typing import Any

from src.bridge.admin_task_runtime import _resume_availability_sweep


class _Availability:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls = 0
        self.error = error

    def resume_sweep_if_pending(self) -> dict[str, Any]:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return {"resumed": True}


class _Root:
    def __init__(self, availability: _Availability) -> None:
        self.availability = availability
        self.logs: list[tuple[str, str, dict[str, Any]]] = []

    def _get_job_availability_service(self) -> _Availability:
        return self.availability

    def bridge_log(self, level: str, event: str, **fields: Any) -> None:
        self.logs.append((level, event, fields))


def test_startup_resume_hook_continues_pending_sweep() -> None:
    availability = _Availability()
    root = _Root(availability)

    _resume_availability_sweep(root)

    assert availability.calls == 1
    assert root.logs == []


def test_startup_resume_hook_logs_failure_and_does_not_block_startup() -> None:
    availability = _Availability(error=RuntimeError("boom"))
    root = _Root(availability)

    _resume_availability_sweep(root)

    assert availability.calls == 1
    assert root.logs == [("warn", "availability_sweep_resume_failed", {"error": "RuntimeError"})]
