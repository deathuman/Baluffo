"""The scrapy static parent trusts a valid crawl envelope over exit code 1."""

from __future__ import annotations

import json
from unittest import mock

from src.jobs.adapters import static_scrapy


def test_runner_envelope_with_nonzero_exit_does_not_add_subprocess_error() -> None:
    envelope = {
        "ok": False,
        "jobs": [],
        "details": [
            {
                "status": "error",
                "error": "Gameloft: no entries processed",
                "classification": "parse_error",
            }
        ],
        "partialErrors": ["Gameloft: no entries processed"],
    }
    fake_result = mock.Mock()
    fake_result.stdout = json.dumps(envelope).encode("utf-8")
    fake_result.stderr = b"robotstxt denied warning"
    fake_result.returncode = 1
    with mock.patch("subprocess.run", return_value=fake_result):
        parsed, errors = static_scrapy._run_runner_envelope(
            source_name="Gameloft",
            pages=["https://www.gameloft.com/jobs"],
            runner_path=static_scrapy.Path("runner.py"),
            config={},
            timeout_s=5,
        )
    assert parsed == envelope
    assert errors == []
