from src.bridge.task_lifecycle_compact import _compact_lifecycle_progress


def test_fetch_lifecycle_progress_preserves_raw_and_final_count_contract() -> None:
    compact = _compact_lifecycle_progress(
        "fetch",
        {
            "active": False,
            "phaseKey": "completed",
            "counts": {
                "sourceCount": 1,
                "outputCount": 88,
                "rawKeptCount": 20,
                "sourceKeptCount": 20,
                "canonicalKept": 108,
                "seededCanonicalCount": 88,
                "finalOutputCount": 88,
                "outputBasis": "deduplicated",
            },
        },
    )

    assert compact["counts"] == {
        "sourceCount": 1,
        "outputCount": 88,
        "rawKeptCount": 20,
        "sourceKeptCount": 20,
        "canonicalKept": 108,
        "seededCanonicalCount": 88,
        "finalOutputCount": 88,
        "outputBasis": "deduplicated",
    }
