from __future__ import annotations

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

ERCOT_TZ = ZoneInfo("US/Central")


def utc_now() -> datetime:
    return datetime.now(UTC)


def ercot_now() -> datetime:
    return datetime.now(ERCOT_TZ)


def parse_watermark(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=ERCOT_TZ)
    return parsed.astimezone(ERCOT_TZ)


def format_pubapi_ts(value: datetime, *, date_only: bool = False) -> str:
    local = value.astimezone(ERCOT_TZ)
    if date_only:
        return local.strftime("%Y-%m-%d")
    return local.strftime("%Y-%m-%dT%H:%M:%S")


def lookback_window(
    *,
    watermark: str | None,
    first_lookback_minutes: int,
    overlap_minutes: int,
    date_only: bool = False,
    now: datetime | None = None,
) -> tuple[datetime, datetime]:
    end = (now or ercot_now()).astimezone(ERCOT_TZ)
    if watermark:
        start = parse_watermark(watermark) - timedelta(minutes=overlap_minutes)
    else:
        start = end - timedelta(minutes=first_lookback_minutes)
    if date_only:
        start = start.replace(hour=0, minute=0, second=0, microsecond=0)
    return start, end
