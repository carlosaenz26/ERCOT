from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path

from ercot_ingest.auth_pubapi import PubApiAuth
from ercot_ingest.checkpoint import CheckpointStore
from ercot_ingest.config import load_registry
from ercot_ingest.http_client import HttpClient, HttpError
from ercot_ingest.landing import LandingWriter
from ercot_ingest.models import (
    Checkpoint,
    DatasetSpec,
    ExtractBatch,
    Registry,
    SourceKind,
)
from ercot_ingest.settings import Settings
from ercot_ingest.sources.base import SourceAdapter
from ercot_ingest.sources.dashboards import DashboardSource
from ercot_ingest.sources.pubapi import PubApiSource
from ercot_ingest.sources.replay import ReplaySource

logger = logging.getLogger(__name__)


@dataclass
class DatasetResult:
    dataset_id: str
    status: str
    source: str | None = None
    records: int = 0
    skipped: bool = False
    landing_path: str | None = None
    error: str | None = None


@dataclass
class PollReport:
    results: list[DatasetResult] = field(default_factory=list)

    @property
    def failed(self) -> list[DatasetResult]:
        return [item for item in self.results if item.status == "error"]


class Poller:
    def __init__(self, settings: Settings | None = None):
        self.settings = settings or Settings()
        self.registry: Registry = load_registry(self.settings)
        self.checkpoints = CheckpointStore(self.settings)
        self.landing = LandingWriter(self.settings)
        self.http = HttpClient(self.settings)
        auth = PubApiAuth(self.settings, self.http)
        self.sources: dict[SourceKind, SourceAdapter] = {
            SourceKind.PUBAPI: PubApiSource(self.settings, self.http, auth),
            SourceKind.DASHBOARD: DashboardSource(self.http),
            SourceKind.REPLAY: ReplaySource(self.settings),
        }

    def close(self) -> None:
        self.http.close()

    def __enter__(self) -> Poller:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def poll(
        self,
        dataset_ids: list[str] | None = None,
        *,
        force: bool = False,
        start: str | None = None,
        end: str | None = None,
        source_override: SourceKind | None = None,
    ) -> PollReport:
        report = PollReport()
        targets = self._select(dataset_ids)
        for dataset in targets:
            report.results.append(
                self._poll_one(
                    dataset,
                    force=force,
                    start=start,
                    end=end,
                    source_override=source_override,
                )
            )
        return report

    def _select(self, dataset_ids: list[str] | None) -> list[DatasetSpec]:
        if not dataset_ids:
            return self.registry.enabled()
        return [self.registry.get(dataset_id) for dataset_id in dataset_ids]

    def _poll_one(
        self,
        dataset: DatasetSpec,
        *,
        force: bool,
        start: str | None,
        end: str | None,
        source_override: SourceKind | None,
    ) -> DatasetResult:
        checkpoint = self.checkpoints.load(dataset.id)
        adapters = self._adapters_for(dataset, source_override)
        if not adapters:
            message = f"No available source for {dataset.id}"
            logger.warning(message)
            checkpoint.last_status = "skipped"
            checkpoint.last_error = message
            self.checkpoints.save(checkpoint)
            return DatasetResult(dataset_id=dataset.id, status="skipped", error=message)

        last_error: Exception | None = None
        for adapter in adapters:
            try:
                batch = adapter.fetch(dataset, checkpoint, start=start, end=end)
                return self._persist(dataset, checkpoint, batch, force=force)
            except Exception as exc:  # noqa: BLE001 - we try the next adapter
                last_error = exc
                logger.warning("Source %s failed for %s: %s", adapter.kind, dataset.id, exc)

        message = str(last_error) if last_error else "unknown error"
        checkpoint.last_status = "error"
        checkpoint.last_error = message
        self.checkpoints.save(checkpoint)
        return DatasetResult(dataset_id=dataset.id, status="error", error=message)

    def _persist(
        self,
        dataset: DatasetSpec,
        checkpoint: Checkpoint,
        batch: ExtractBatch,
        *,
        force: bool,
    ) -> DatasetResult:
        unchanged = (
            not force
            and bool(batch.records)
            and checkpoint.last_content_sha256 == batch.content_sha256
        )
        path: Path | None = None
        if unchanged:
            status = "unchanged"
        elif not batch.records:
            status = "empty"
        else:
            path = self.landing.write(batch)
            status = "ok"

        checkpoint.watermark = batch.watermark or checkpoint.watermark
        checkpoint.last_extract_id = batch.extract_id
        checkpoint.last_content_sha256 = batch.content_sha256
        checkpoint.last_status = status
        checkpoint.last_record_count = len(batch.records)
        checkpoint.last_source = str(batch.source)
        checkpoint.last_error = None
        self.checkpoints.save(checkpoint)
        return DatasetResult(
            dataset_id=dataset.id,
            status=status,
            source=str(batch.source),
            records=len(batch.records),
            skipped=unchanged,
            landing_path=str(path) if path else None,
        )

    def _adapters_for(
        self,
        dataset: DatasetSpec,
        source_override: SourceKind | None,
    ) -> list[SourceAdapter]:
        mode = source_override or self.settings.source_mode
        if mode == SourceKind.AUTO:
            ordered = [dataset.primary_source]
            if dataset.fallback_source:
                ordered.append(dataset.fallback_source)
        else:
            ordered = [mode]

        adapters: list[SourceAdapter] = []
        seen: set[SourceKind] = set()
        for kind in ordered:
            if kind in seen or kind == SourceKind.AUTO:
                continue
            seen.add(kind)
            adapter = self.sources.get(kind)
            if adapter and adapter.available(dataset):
                adapters.append(adapter)
        return adapters


def require_pubapi(settings: Settings) -> None:
    if not settings.has_pubapi_credentials():
        raise HttpError(
            "Official ERCOT Public API credentials are not configured. "
            "Dashboard fallbacks can still run with --source dashboard or --source replay."
        )
