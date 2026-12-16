from src.bridge.report_normalizer import normalize_fetch_report_contract
from src.jobs.common.contracts_source_reports import normalize_source_report_row


def test_fetch_report_normalizers_preserve_partial_failure_with_429_count() -> None:
    payload = {
        "sources": [
            {
                "name": "workable_sources",
                "status": "ok",
                "adapter": "workable",
                "studio": "multiple",
                "partialErrors": ["workable:Board A: HTTP 429", "workable:Board B: HTTP 429"],
                "partialFailure": {
                    "summary": "2/3 boards failed (2 HTTP 429)",
                    "failedBoards": 2,
                    "totalBoards": 3,
                    "succeededBoards": 1,
                    "skippedBoards": 0,
                    "rateLimitedBoards": 2,
                    "http429Count": 2,
                },
            }
        ]
    }

    bridge_row = normalize_fetch_report_contract(payload)["sources"][0]
    jobs_row = normalize_source_report_row(payload["sources"][0])

    for row in (bridge_row, jobs_row):
        assert row["partialErrors"] == [
            "workable:Board A: HTTP 429",
            "workable:Board B: HTTP 429",
        ]
        assert row["partialFailure"]["summary"] == "2/3 boards failed (2 HTTP 429)"
        assert row["partialFailure"]["http429Count"] == 2
