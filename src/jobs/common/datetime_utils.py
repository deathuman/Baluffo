"""Datetime parsing/formatting helpers for jobs pipeline payloads."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any

from src.jobs.text_utils import clean_text


def _parse_epoch_timestamp(value: int | float) -> datetime | None:
    num = float(value)
    if num <= 0:
        return None
    if num > 10_000_000_000:
        num /= 1000.0
    try:
        return datetime.fromtimestamp(num, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _parse_iso_datetime_text(text: str) -> datetime | None:
    text = re.sub(r"\s+(?:UTC|GMT)$", "+00:00", text, flags=re.IGNORECASE)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


_DAY_FIRST_DATE_FORMATS = ("%d %b %Y", "%d %B %Y", "%d.%m.%Y")


def _parse_day_first_datetime_text(text: str) -> datetime | None:
    for fmt in _DAY_FIRST_DATE_FORMATS:
        try:
            return datetime.strptime(text, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


_RELATIVE_DATETIME_RE = re.compile(
    r"^(?:posted\s+)?(?:(?P<named>today|yesterday|just\s+now|now)|"
    r"(?P<count>\d+|an?)\+?\s*(?P<unit>second|minute|hour|day|week|month|year)s?\s+ago)$",
    flags=re.IGNORECASE,
)


def _utc_now(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(UTC)
    if now.tzinfo is None:
        return now.replace(tzinfo=UTC)
    return now.astimezone(UTC)


def _parse_relative_datetime_text(text: str, *, now: datetime | None) -> datetime | None:
    match = _RELATIVE_DATETIME_RE.fullmatch(text)
    if not match:
        return None
    base = _utc_now(now)
    named = clean_text(match.group("named")).lower()
    if named in {"today", "just now", "now"}:
        return base
    if named == "yesterday":
        return base - timedelta(days=1)
    count_text = clean_text(match.group("count")).lower()
    count = 1 if count_text in {"a", "an"} else int(count_text)
    unit = clean_text(match.group("unit")).lower()
    if unit == "month":
        return base - timedelta(days=30 * count)
    if unit == "year":
        return base - timedelta(days=365 * count)
    return base - timedelta(**{f"{unit}s": count})


def parse_datetime(value: Any, *, now: datetime | None = None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return _parse_epoch_timestamp(value)
    text = clean_text(value)
    if not text:
        return None
    if re.fullmatch(r"\d{10,13}", text):
        return parse_datetime(int(text))
    parsed = _parse_iso_datetime_text(text)
    if parsed is not None:
        return parsed
    parsed = _parse_relative_datetime_text(text, now=now)
    if parsed is not None:
        return parsed
    return _parse_day_first_datetime_text(text)


def to_iso(value: Any, *, now: datetime | None = None) -> str:
    dt = parse_datetime(value, now=now)
    return dt.isoformat() if dt else ""


def posted_ts(value: Any) -> float:
    dt = parse_datetime(value)
    return dt.timestamp() if dt else 0.0
