"""Registry cleanup dry-run and host-matching behavior."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from tests.tools.registry_cleanup_plan_helpers import (
    _active_bytes,
    _fixture,
    _run,
    _verdict,
    _write_registry,
)


def test_dry_run_prints_the_plan_and_writes_nothing(tmp_path: Path) -> None:
    data, verdicts, repoint_map = _fixture(tmp_path)
    before = _active_bytes(data)
    result = _run(
        "--data-dir",
        str(data),
        "--verdicts",
        str(verdicts),
        "--repoint-map",
        str(repoint_map),
    )
    assert result.returncode == 0, result.stderr
    assert "RETIRE BOARD (host root and URL both gone) - 1" in result.stdout
    assert "RETIRE SEED (host alive, registered URL never worked) - 1" in result.stdout
    assert "REPOINT (host alive, URL drifted) - 1" in result.stdout
    assert "https://moved.example/careers" in result.stdout
    assert "retire 2" in result.stdout
    assert _active_bytes(data) == before


def test_last_source_guard_groups_canonical_studios_and_flags_emptied_groups(
    tmp_path: Path,
) -> None:
    """A retire is flagged only when its canonical studio/tenant group is emptied.

    Twin Studio's parenthetical and case variants are one family, so retiring two of
    three rows is not a last-source event. Two rows both retiring from Both Studio is
    one, even though neither row is the last row in the unmodified registry. The
    generic ``jobs`` label falls back to host, so jobs-a is not kept alive by an
    unrelated jobs-b row.
    """
    data = tmp_path / "data"
    _write_registry(
        data,
        [
            {
                "id": "static:listing_url:https://solo.example/careers",
                "studio": "Solo Studio",
                "pages": ["https://solo.example/careers"],
            },
            {
                "id": "static:listing_url:https://twin-a.example/careers",
                "studio": "Twin Studio",
                "pages": ["https://twin-a.example/careers"],
            },
            {
                "id": "static:listing_url:https://twin-b.example/careers",
                "studio": "Twin Studio (Parent)",
                "pages": ["https://twin-b.example/careers"],
            },
            {
                "id": "static:listing_url:https://twin-c.example/careers",
                "studio": "twin studio",
                "pages": ["https://twin-c.example/careers"],
            },
            {
                "id": "static:listing_url:https://jobs-a.example/jobs",
                "studio": "jobs",
                "name": "jobs",
                "pages": ["https://jobs-a.example/jobs"],
            },
            {
                "id": "static:listing_url:https://jobs-b.example/jobs",
                "studio": "jobs",
                "name": "jobs",
                "pages": ["https://jobs-b.example/jobs"],
            },
            {
                "id": "static:listing_url:https://both-a.example/careers",
                "studio": "Both Studio",
                "pages": ["https://both-a.example/careers"],
            },
            {
                "id": "static:listing_url:https://both-b.example/careers",
                "studio": "both studio",
                "pages": ["https://both-b.example/careers"],
            },
        ],
    )
    verdicts = tmp_path / "verdicts.json"
    verdicts.write_text(
        json.dumps(
            [
                _verdict("https://solo.example/careers", verdict="retire_stale_seed"),
                _verdict("https://twin-a.example/careers", verdict="retire_stale_seed"),
                _verdict("https://twin-c.example/careers", verdict="retire_stale_seed"),
                _verdict("https://jobs-a.example/jobs", verdict="retire_stale_seed"),
                _verdict("https://both-a.example/careers", verdict="retire_stale_seed"),
                _verdict("https://both-b.example/careers", verdict="retire_stale_seed"),
            ],
            indent=2,
        ),
        encoding="utf-8",
    )

    result = _run("--data-dir", str(data), "--verdicts", str(verdicts))
    assert result.returncode == 0, result.stderr
    marker = "LAST SOURCE (studio/tenant loses its last active source) - 3 groups / 4 retires"
    assert marker in result.stdout
    section = result.stdout.split(marker, 1)[1].split("\n\n", 1)[0]
    assert "Solo Studio" in section
    assert "Both Studio" in section
    assert "both-a.example/careers" in section
    assert "both-b.example/careers" in section
    assert "jobs-a.example" in section
    assert "Twin Studio" not in section
    assert "jobs-b.example" not in section


def test_pending_cleanup_plan_classifies_snapshot_without_writing(tmp_path: Path) -> None:
    dead_url = "https://dead.example/careers"
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(
        json.dumps(
            {
                "active_all": [
                    {
                        "id": "static:listing_url:https://active.example/careers",
                        "adapter": "static",
                        "listing_url": "https://active.example/careers",
                    }
                ],
                "pending_all": [
                    {
                        "id": f"static:listing_url:{dead_url}",
                        "adapter": "static",
                        "listing_url": dead_url,
                    },
                    {
                        "id": "static:listing_url:https://healthy.example/careers",
                        "adapter": "static",
                        "listing_url": "https://healthy.example/careers",
                    },
                    {
                        "id": "static:listing_url:https://studio.example/careers",
                        "adapter": "static",
                        "listing_url": "https://studio.example/careers",
                        "jobsFound": 3,
                    },
                    {
                        "id": "static:listing_url:https://studio.example/jobs",
                        "adapter": "static",
                        "listing_url": "https://studio.example/jobs",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    csv_path = tmp_path / "retire_candidates.csv"
    csv_path.write_text(
        "category,source_id,adapter,url,http,jobs,reason\n"
        f"weak_static,static:listing_url:{dead_url},static,{dead_url},404,0,dead\n"
        "weak_static,static:listing_url:https://healthy.example/careers,static,"
        "https://healthy.example/careers,200,0,empty\n"
        "weak_static,static:listing_url:https://active.example/careers,static,"
        "https://active.example/careers,200,2,reprobe\n"
        "weak_static,static:listing_url:https://studio.example/careers,static,"
        "https://studio.example/careers,200,2,reprobe\n",
        encoding="utf-8",
    )
    out = tmp_path / "plan.json"
    before = snapshot.read_bytes()

    result = _run(
        "--pending-cleanup",
        "--snapshot",
        str(snapshot),
        "--retire-candidates",
        str(csv_path),
        "--json-out",
        str(out),
    )

    assert result.returncode == 0, result.stderr
    assert "retire 1" in result.stdout
    assert "empty-but-healthy 1" in result.stdout
    assert "reprobe 2" in result.stdout
    assert "merge 1 chains" in result.stdout
    plan = json.loads(out.read_text(encoding="utf-8"))
    assert plan["counts"]["merge_chains"] == 1
    assert plan["counts"]["merge_rows"] == 1
    assert plan["chains"][0]["canonicalId"] == "static:listing_url:https://studio.example/careers"
    assert snapshot.read_bytes() == before


def test_pending_cleanup_reprobe_cli_runs_card_extractor_on_past_jobs_pages(
    tmp_path: Path,
) -> None:
    job_cards = (
        b'<html><body><table class="jobs-table"><tbody>'
        b'<tr class="job-row"><td><a href="/jobs/1">Gameplay Engineer</a></td>'
        b"<td>Remote</td></tr></tbody></table></body></html>"
    )

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            body = job_cards if self.path == "/jobs" else b"<html><body>empty</body></html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        jobs_url = f"http://127.0.0.1:{port}/jobs"
        empty_url = f"http://127.0.0.1:{port}/empty"
        jobs_id = f"static:listing_url:{jobs_url}"
        empty_id = f"static:listing_url:{empty_url}"
        snapshot = tmp_path / "snapshot.json"
        snapshot.write_text(
            json.dumps(
                {
                    "active_all": [],
                    "pending_all": [
                        {"id": jobs_id, "adapter": "static", "listing_url": jobs_url},
                        {"id": empty_id, "adapter": "static", "listing_url": empty_url},
                    ],
                }
            ),
            encoding="utf-8",
        )
        csv_path = tmp_path / "weak.csv"
        csv_path.write_text(
            "category,source_id,adapter,url,http,jobs,reason\n"
            f"weak_static,{jobs_id},static,{jobs_url},200,2,reprobe\n"
            f"weak_static,{empty_id},static,{empty_url},200,2,reprobe\n",
            encoding="utf-8",
        )
        results_path = tmp_path / "reprobe.json"
        result = _run(
            "--pending-cleanup",
            "--snapshot",
            str(snapshot),
            "--retire-candidates",
            str(csv_path),
            "--reprobe",
            "--no-browser-reprobe",
            "--reprobe-out",
            str(results_path),
        )
    finally:
        server.shutdown()
        server.server_close()

    assert result.returncode == 0, result.stderr
    assert "REPROBE RESULTS - 2 (keep 1, empty_healthy 1, failed 0)" in result.stdout
    results = {item["id"]: item for item in json.loads(results_path.read_text(encoding="utf-8"))}
    assert results[jobs_id]["decision"] == "keep"
    assert results[jobs_id]["jobs"] == 1
    assert results[jobs_id]["method"] == "card_extractor"
    assert results[empty_id]["decision"] == "empty_healthy"
    assert results[empty_id]["jobs"] == 0


def test_host_matching_beats_the_registered_path(tmp_path: Path) -> None:
    # The dead row is registered at /old-careers and the verdict names /careers: only a
    # host match can pair them.
    data, verdicts, _ = _fixture(tmp_path)
    result = _run("--data-dir", str(data), "--verdicts", str(verdicts))
    assert result.returncode == 0, result.stderr
    assert "static:name:gone" in result.stdout
    assert "unmatched: 0" in result.stdout


def test_registered_url_in_the_name_disambiguates_a_shared_host(tmp_path: Path) -> None:
    """A failing URL on a shared ATS host must not make every row on that host a match."""
    data = tmp_path / "data"
    _write_registry(
        data,
        [
            {
                "id": "static:name:chronicler",
                "studio": "Chronicler",
                "adapter": "static",
                "registryState": "active",
                "pages": ["https://www.chroniclersoftware.com/careers"],
            },
            {
                "id": "static:name:rippling-a",
                "studio": "Rippling A",
                "adapter": "static",
                "registryState": "active",
                "pages": ["https://ats.rippling.com/careers"],
            },
            {
                "id": "static:name:rippling-b",
                "studio": "Rippling B",
                "adapter": "static",
                "registryState": "active",
                "pages": ["https://ats.rippling.com/careers/jobs"],
            },
        ],
    )
    verdicts = tmp_path / "verdicts.json"
    verdicts.write_text(
        json.dumps(
            [
                _verdict(
                    "https://www.chroniclersoftware.com/careers",
                    failing="https://ats.rippling.com/careers/123",
                )
            ],
            indent=2,
        ),
        encoding="utf-8",
    )
    result = _run("--data-dir", str(data), "--verdicts", str(verdicts))
    assert result.returncode == 0, result.stderr
    assert "ambiguous: 0" in result.stdout
    assert "static:name:chronicler" in result.stdout
    assert "static:name:rippling" not in result.stdout
