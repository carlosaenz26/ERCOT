from __future__ import annotations

from uuid import uuid4

from ercot_ingest.auth_pubapi import PubApiAuth
from ercot_ingest.clock import format_pubapi_ts, lookback_window, parse_watermark, utc_now
from ercot_ingest.hashing import sha256_json
from ercot_ingest.http_client import HttpClient
from ercot_ingest.models import Checkpoint, DatasetSpec, ExtractBatch, SourceKind
from ercot_ingest.settings import Settings
from ercot_ingest.sources.base import SourceAdapter


class PubApiSource(SourceAdapter):
    kind = SourceKind.PUBAPI

    def __init__(self, settings: Settings, http: HttpClient, auth: PubApiAuth):
        self.settings = settings
        self.http = http
        self.auth = auth

    def available(self, dataset: DatasetSpec) -> bool:
        return dataset.pubapi is not None and self.settings.has_pubapi_credentials()

    def fetch(
        self,
        dataset: DatasetSpec,
        checkpoint: Checkpoint,
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> ExtractBatch:
        if dataset.pubapi is None:
            raise ValueError(f"{dataset.id} has no pubapi spec")

        spec = dataset.pubapi
        if start and end:
            window_start = parse_watermark(start)
            window_end = parse_watermark(end)
        else:
            window_start, window_end = lookback_window(
                watermark=checkpoint.watermark,
                first_lookback_minutes=spec.first_lookback_minutes,
                overlap_minutes=10,
                date_only=spec.date_only,
            )

        params = {
            spec.param_from: format_pubapi_ts(window_start, date_only=spec.date_only),
            spec.param_to: format_pubapi_ts(window_end, date_only=spec.date_only),
            "size": spec.page_size or 10_000,
            "page": 1,
        }
        url = f"{self.settings.pubapi_base_url}{spec.endpoint}"
        records = self._paginate(url, params)
        watermark = _max_field(records, spec.incremental_field) or format_pubapi_ts(
            window_end, date_only=spec.date_only
        )
        return ExtractBatch(
            extract_id=uuid4().hex,
            iso="ercot",
            dataset_id=dataset.id,
            source=self.kind,
            extracted_at=utc_now(),
            source_uri=url,
            watermark=watermark,
            records=records,
            content_sha256=sha256_json(records),
        )

    def _paginate(self, url: str, params: dict) -> list[dict]:
        records: list[dict] = []
        page = 1
        total_pages = 1
        while page <= total_pages:
            params = {**params, "page": page}
            payload = self.http.get_json(url, headers=self.auth.headers(), params=params)
            page_rows = _extract_rows(payload)
            records.extend(page_rows)
            meta = payload.get("_meta") or payload.get("meta") or {}
            total_pages = int(meta.get("totalPages") or meta.get("total_pages") or 1)
            page += 1
            if not page_rows:
                break
        return records


def _extract_rows(payload: object) -> list[dict]:
    if isinstance(payload, list):
        return [row for row in payload if isinstance(row, dict)]
    if not isinstance(payload, dict):
        return []
    for key in ("data", "fields", "records", "value"):
        value = payload.get(key)
        if isinstance(value, list):
            return [row for row in value if isinstance(row, dict)]
    return []


def _max_field(records: list[dict], field: str) -> str | None:
    values: list[str] = []
    for record in records:
        value = record.get(field)
        if value is None:
            continue
        values.append(str(value))
    return max(values) if values else None
