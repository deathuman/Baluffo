"""Source health scoring utilities."""

from datetime import UTC, datetime


def get_top_failing_sources(
    source_states: dict[str, dict],
    limit: int = 10,
) -> list[dict]:
    """Get top failing sources by consecutive failures.

    Args:
        source_states: Dict of source name -> source state
        limit: Maximum number of sources to return

    Returns:
        List of sources with highest failure counts
    """
    failures = [
        {
            "name": name,
            "consecutiveFailures": state.get("consecutiveFailures", 0),
            "lastFailureAt": state.get("lastFailureAt"),
            "lastError": state.get("lastError"),
            "lastFailureBucket": state.get("lastFailureBucket"),
        }
        for name, state in source_states.items()
        if state.get("consecutiveFailures", 0) > 0
    ]
    failures.sort(key=lambda x: x["consecutiveFailures"], reverse=True)
    return failures[:limit]


def get_top_zero_kept_sources(
    source_states: dict[str, dict],
    limit: int = 10,
) -> list[dict]:
    """Get top sources by consecutive zero-kept runs.

    Args:
        source_states: Dict of source name -> source state
        limit: Maximum number of sources to return

    Returns:
        List of sources with highest zero-kept counts
    """
    zero_kept = [
        {
            "name": name,
            "consecutiveZeroKept": state.get("consecutiveZeroKept", 0),
            "lastRunAt": state.get("lastRunAt"),
            "lastKeptCount": state.get("lastKeptCount", 0),
            "lastFailureBucket": state.get("lastFailureBucket"),
        }
        for name, state in source_states.items()
        if state.get("consecutiveZeroKept", 0) > 0
    ]
    zero_kept.sort(key=lambda x: x["consecutiveZeroKept"], reverse=True)
    return zero_kept[:limit]


def get_top_slow_sources(
    source_states: dict[str, dict],
    limit: int = 10,
) -> list[dict]:
    """Get top slowest sources by median latency.

    Args:
        source_states: Dict of source name -> source state
        limit: Maximum number of sources to return

    Returns:
        List of slowest sources
    """
    latencies = [
        {
            "name": name,
            "lastDurationMs": state.get("lastDurationMs", 0),
            "recentLatencies": state.get("recentLatencies", []),
        }
        for name, state in source_states.items()
        if state.get("lastDurationMs", 0) > 0
    ]
    latencies.sort(key=lambda x: x["lastDurationMs"], reverse=True)
    return latencies[:limit]


def get_quarantined_sources(
    source_states: dict[str, dict],
    *,
    now: datetime | None = None,
) -> list[dict]:
    """Get all currently quarantined sources.

    Args:
        source_states: Dict of source name -> source state
        now: Optional current time; defaults to the current UTC time

    Returns:
        List of quarantined sources with reasons
    """
    current_time = datetime.now(UTC) if now is None else now
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=UTC)
    quarantined = []
    for name, state in source_states.items():
        quarantined_until = state.get("quarantinedUntilAt")
        if quarantined_until:
            try:
                until_dt = datetime.fromisoformat(quarantined_until.replace("Z", "+00:00"))
                if until_dt > current_time:
                    reason = "consecutive_failures"
                    if state.get("consecutiveZeroKept", 0) >= 3:
                        reason = "consecutive_zero_kept"
                    quarantined.append(
                        {
                            "name": name,
                            "quarantinedUntilAt": quarantined_until,
                            "reason": reason,
                            "consecutiveFailures": state.get("consecutiveFailures", 0),
                            "consecutiveZeroKept": state.get("consecutiveZeroKept", 0),
                        }
                    )
            except (AttributeError, TypeError, ValueError):
                pass
    return quarantined
