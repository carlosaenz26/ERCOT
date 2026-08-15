from datetime import datetime
from zoneinfo import ZoneInfo

from ercot_ingest.clock import format_pubapi_ts, lookback_window
from ercot_ingest.sources.pubapi import _extract_rows, _max_field

CENTRAL = ZoneInfo("US/Central")


def test_lookback_uses_overlap_from_watermark() -> None:
    now = datetime(2026, 8, 14, 13, 5, tzinfo=CENTRAL)
    start, end = lookback_window(
        watermark="2026-08-14T12:55:00-05:00",
        first_lookback_minutes=120,
        overlap_minutes=10,
        now=now,
    )
    assert start == datetime(2026, 8, 14, 12, 45, tzinfo=CENTRAL)
    assert end == now


def test_first_run_lookback_and_date_only() -> None:
    now = datetime(2026, 8, 14, 13, 5, tzinfo=CENTRAL)
    start, end = lookback_window(
        watermark=None,
        first_lookback_minutes=1440,
        overlap_minutes=10,
        date_only=True,
        now=now,
    )
    assert start.hour == 0
    assert start.day == 13
    assert end == now


def test_format_pubapi_ts() -> None:
    ts = datetime(2026, 8, 14, 13, 0, tzinfo=CENTRAL)
    assert format_pubapi_ts(ts) == "2026-08-14T13:00:00"
    assert format_pubapi_ts(ts, date_only=True) == "2026-08-14"


def test_extract_rows_and_watermark() -> None:
    payload = {
        "_meta": {"totalPages": 1},
        "data": [
            {"SCEDTimestamp": "2026-08-14T12:55:00", "LMP": 1},
            {"SCEDTimestamp": "2026-08-14T13:00:00", "LMP": 2},
        ],
    }
    rows = _extract_rows(payload)
    assert len(rows) == 2
    assert _max_field(rows, "SCEDTimestamp") == "2026-08-14T13:00:00"
