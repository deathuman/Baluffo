"""A single source's failure must fail that source, not the whole fetch run.

Found while recording the full-source corpus epoch (2,046 loaders): a static board's templated
detail link -- ``/careers/" + root + "/moonactive-position?uid=%22+++key+++%22`` -- reached
``urllib`` and raised ``http.client.InvalidURL``. That class was not in the pipeline's
"expected source operation" set, so it escaped the worker future and killed the run at source
1,579 of 2,046. A URL that can never be fetched is a source-level failure with a message,
exactly like a timeout, and the remaining boards still have to run.

The same rule now covers every exception type: an adapter's KeyError or AttributeError is a
per-source error too, and its message names the exception class so the report distinguishes a
bug from a timeout.
"""

from __future__ import annotations

import sys
from http.client import InvalidURL
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from src.jobs import pipeline_source_results  # noqa: E402


def test_a_malformed_url_is_a_source_failure_not_a_run_failure() -> None:
    """The loader boundary converts it to ``_SourceExecutionFailure``, which ``execute_loader``
    reports as ``status == "error"`` with the message; the failure bucket machinery then sees a
    normal error instead of the run dying inside a ``future.result()``."""

    def loader(**_kwargs: Any) -> list[Any]:
        raise InvalidURL("URL can't contain control characters")

    with pytest.raises(pipeline_source_results._SourceExecutionFailure) as raised:
        pipeline_source_results._run_loader_and_record_fetch(
            name="static_source::static:listing_url:https://boards.example.com/jobs",
            loader=loader,
            accepted_kwargs={},
            report={},
            report_loss={},
            progress_callback=lambda **_kwargs: None,
        )

    assert "control characters" in str(raised.value)


@pytest.mark.parametrize(
    "error",
    [
        KeyError("jobs"),
        AttributeError("'NoneType' object has no attribute 'text'"),
        TypeError("unsupported operand type(s)"),
        IndexError("list index out of range"),
    ],
)
def test_an_unexpected_adapter_exception_is_a_source_failure(error: Exception) -> None:
    """The boundary is type-complete: a bug in one adapter fails one source."""

    def loader(**_kwargs: Any) -> list[Any]:
        raise error

    with pytest.raises(pipeline_source_results._SourceExecutionFailure) as raised:
        pipeline_source_results._run_loader_and_record_fetch(
            name="greenhouse:boards.greenhouse.io/example",
            loader=loader,
            accepted_kwargs={},
            report={},
            report_loss={},
            progress_callback=lambda **_kwargs: None,
        )

    message = str(raised.value)
    assert message.startswith(f"unexpected {type(error).__name__}:")
    assert str(error) in message


def test_a_memory_error_at_the_loader_aborts_the_run() -> None:
    """An exhausted heap is not one source's failure: it must escape unchanged."""

    def loader(**_kwargs: Any) -> list[Any]:
        raise MemoryError()

    with pytest.raises(MemoryError):
        pipeline_source_results._run_loader_and_record_fetch(
            name="greenhouse:boards.greenhouse.io/example",
            loader=loader,
            accepted_kwargs={},
            report={},
            report_loss={},
            progress_callback=lambda **_kwargs: None,
        )


def test_a_memory_error_at_the_normalizer_aborts_the_run(monkeypatch) -> None:
    """Same boundary rule on the other side of the source pipeline."""

    class _ExhaustedNormalizer:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def process(self, _rows: list[Any]) -> list[Any]:
            raise MemoryError()

    monkeypatch.setattr(pipeline_source_results, "CanonicalNormalizer", _ExhaustedNormalizer)
    config = SimpleNamespace(
        started_at="2026-01-01T00:00:00Z",
        timeout_s=5,
        retries=0,
        backoff_s=0,
        google_sheets_redirect_concurrency=1,
    )

    with pytest.raises(MemoryError):
        pipeline_source_results._canonicalize_source_rows(
            name="greenhouse:boards.greenhouse.io/example",
            raw_rows=[{}],
            config=config,
            fetch_text_limited=lambda *_args, **_kwargs: "",
            redirect_resolver=SimpleNamespace(resolve=lambda url: url),
            report={},
            report_loss={},
            progress_callback=lambda **_kwargs: None,
        )


def test_an_expected_operation_failure_keeps_its_message_shape() -> None:
    def loader(**_kwargs: Any) -> list[Any]:
        raise RuntimeError("board answered 500")

    with pytest.raises(pipeline_source_results._SourceExecutionFailure) as raised:
        pipeline_source_results._run_loader_and_record_fetch(
            name="greenhouse:boards.greenhouse.io/example",
            loader=loader,
            accepted_kwargs={},
            report={},
            report_loss={},
            progress_callback=lambda **_kwargs: None,
        )

    assert str(raised.value) == "board answered 500"


def test_the_conversion_helper_only_prefixes_unexpected_types() -> None:
    expected = pipeline_source_results._source_execution_failure(ValueError("bad row"))
    assert str(expected) == "bad row"

    unexpected = pipeline_source_results._source_execution_failure(KeyError("jobs"))
    assert str(unexpected) == "unexpected KeyError: 'jobs'"
