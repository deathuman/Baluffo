from __future__ import annotations

from datetime import UTC, date, datetime

CHECKPOINT_TAG_NAME = "last-known-good"
CHECKPOINT_ROLLBACK_TAG_PREFIX = "rollback-"


def _checkpoint_date(value: date | datetime | None = None) -> date:
    if value is None:
        return datetime.now(UTC).date()
    if isinstance(value, datetime):
        normalized = value if value.tzinfo else value.replace(tzinfo=UTC)
        return normalized.astimezone(UTC).date()
    if isinstance(value, date):
        return value
    raise TypeError("validated_at must be a date, datetime, or None")


def checkpoint_rollback_tag_name(validated_at: date | datetime | None = None) -> str:
    return f"{CHECKPOINT_ROLLBACK_TAG_PREFIX}{_checkpoint_date(validated_at).isoformat()}"


def checkpoint_tag_names(validated_at: date | datetime | None = None) -> tuple[str, ...]:
    return CHECKPOINT_TAG_NAME, checkpoint_rollback_tag_name(validated_at)
