from __future__ import annotations

from uuid import uuid4

from ercot_ingest.clock import utc_now
from ercot_ingest.hashing import sha256_json
from ercot_ingest.http_client import HttpClient
from ercot_ingest.models import Checkpoint, DatasetSpec, ExtractBatch, SourceKind
from ercot_ingest.sources.base import SourceAdapter

DASHBOARD_HOST = "www.ercot.com"


class DashboardSource(SourceAdapter):
    """Unauthenticated ERCOT dashboard JSON. Latest snapshot only."""

    kind = SourceKind.DASHBOARD

    def __init__(self, http: HttpClient):
        self.http = http

    def available(self, dataset: DatasetSpec) -> bool:
        return dataset.dashboard is not None

    def fetch(
        self,
        dataset: DatasetSpec,
        checkpoint: Checkpoint,
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> ExtractBatch:
        if dataset.dashboard is None:
            raise ValueError(f"{dataset.id} has no dashboard spec")
        headers = {}
        if dataset.dashboard.referer:
            headers["Referer"] = dataset.dashboard.referer
            headers["X-Requested-With"] = "XMLHttpRequest"
        payload = self.http.get_json(dataset.dashboard.url, headers=headers)
        records = flatten_dashboard(dataset.id, payload)
        watermark = _latest_timestamp(records)
        return ExtractBatch(
            extract_id=uuid4().hex,
            iso="ercot",
            dataset_id=dataset.id,
            source=self.kind,
            extracted_at=utc_now(),
            source_uri=dataset.dashboard.url,
            watermark=watermark,
            records=records,
            content_sha256=sha256_json(records),
        )


def flatten_dashboard(dataset_id: str, payload: object) -> list[dict]:
    if dataset_id == "rt_load_supply_demand":
        return _flatten_supply_demand(payload)
    if dataset_id == "rt_fuel_mix":
        return _flatten_fuel_mix(payload)
    if dataset_id == "rt_energy_storage":
        return _flatten_energy_storage(payload)
    if isinstance(payload, list):
        return [row for row in payload if isinstance(row, dict)]
    if isinstance(payload, dict):
        return [payload]
    return []


def _flatten_supply_demand(payload: object) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    last_updated = payload.get("lastUpdated")
    rows = []
    for item in payload.get("data") or []:
        if not isinstance(item, dict):
            continue
        rows.append({**item, "lastUpdated": last_updated})
    return rows


def _flatten_fuel_mix(payload: object) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    last_updated = payload.get("lastUpdated")
    monthly = payload.get("monthlyCapacity") or {}
    rows: list[dict] = []
    days = payload.get("data") or {}
    if not isinstance(days, dict):
        return rows
    for day, intervals in days.items():
        if not isinstance(intervals, dict):
            continue
        for ts, fuels in intervals.items():
            if not isinstance(fuels, dict):
                continue
            for fuel, values in fuels.items():
                row = {
                    "day": day,
                    "timestamp": ts,
                    "fuel": fuel,
                    "lastUpdated": last_updated,
                    "seasonalCapacity": monthly.get(fuel),
                }
                if isinstance(values, dict):
                    row.update(values)
                else:
                    row["gen"] = values
                rows.append(row)
    return rows


def _flatten_energy_storage(payload: object) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    rows: list[dict] = []
    for day_key in ("previousDay", "currentDay"):
        block = payload.get(day_key) or {}
        items = block.get("data") if isinstance(block, dict) else None
        if not isinstance(items, list):
            continue
        for item in items:
            if isinstance(item, dict):
                rows.append({**item, "dayPart": day_key})
    return rows


def _latest_timestamp(records: list[dict]) -> str | None:
    for key in ("timestamp", "lastUpdated", "epoch", "SCEDTimestamp"):
        values = [str(row[key]) for row in records if row.get(key) is not None]
        if values:
            return max(values)
    return None
