from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class SourceKind(StrEnum):
    PUBAPI = "pubapi"
    DASHBOARD = "dashboard"
    REPLAY = "replay"
    AUTO = "auto"


class PubApiSpec(BaseModel):
    endpoint: str
    incremental_field: str
    param_from: str
    param_to: str
    first_lookback_minutes: int = 120
    date_only: bool = False
    page_size: int | None = None


class DashboardSpec(BaseModel):
    url: str
    referer: str | None = None


class ReplaySpec(BaseModel):
    fixture: str


class ContractSpec(BaseModel):
    grain: list[str] = Field(default_factory=list)
    units: dict[str, str] = Field(default_factory=dict)


class DatasetSpec(BaseModel):
    id: str
    domain: str
    description: str
    cadence_minutes: int
    enabled: bool = True
    primary_source: SourceKind
    fallback_source: SourceKind | None = None
    emil: str | None = None
    pubapi: PubApiSpec | None = None
    dashboard: DashboardSpec | None = None
    replay: ReplaySpec | None = None
    contract: ContractSpec = Field(default_factory=ContractSpec)
    silver_table: str | None = None


class Registry(BaseModel):
    iso: str = "ercot"
    timezone: str = "US/Central"
    default_page_size: int = 10_000
    default_overlap_minutes: int = 10
    datasets: list[DatasetSpec]

    def get(self, dataset_id: str) -> DatasetSpec:
        for dataset in self.datasets:
            if dataset.id == dataset_id:
                return dataset
        raise KeyError(f"Unknown dataset: {dataset_id}")

    def enabled(self) -> list[DatasetSpec]:
        return [dataset for dataset in self.datasets if dataset.enabled]


class ExtractRecord(BaseModel):
    extract_id: str
    iso: str
    dataset_id: str
    source: SourceKind
    extracted_at: datetime
    source_uri: str
    watermark: str | None
    payload: dict[str, Any]


class ExtractBatch(BaseModel):
    extract_id: str
    iso: str
    dataset_id: str
    source: SourceKind
    extracted_at: datetime
    source_uri: str
    watermark: str | None
    records: list[dict[str, Any]]
    content_sha256: str


class Checkpoint(BaseModel):
    dataset_id: str
    watermark: str | None = None
    last_extract_id: str | None = None
    last_content_sha256: str | None = None
    last_status: str = "never"
    last_record_count: int = 0
    last_source: str | None = None
    last_error: str | None = None
    updated_at: datetime | None = None
