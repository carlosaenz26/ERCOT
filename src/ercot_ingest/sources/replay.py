from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from ercot_ingest.clock import utc_now
from ercot_ingest.hashing import sha256_json
from ercot_ingest.models import Checkpoint, DatasetSpec, ExtractBatch, SourceKind
from ercot_ingest.settings import Settings
from ercot_ingest.sources.base import SourceAdapter
from ercot_ingest.sources.dashboards import flatten_dashboard


class ReplaySource(SourceAdapter):
    """Offline / test adapter that reads checked-in fixtures."""

    kind = SourceKind.REPLAY

    def __init__(self, settings: Settings):
        self.settings = settings

    def available(self, dataset: DatasetSpec) -> bool:
        return dataset.replay is not None and self._path(dataset).exists()

    def fetch(
        self,
        dataset: DatasetSpec,
        checkpoint: Checkpoint,
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> ExtractBatch:
        path = self._path(dataset)
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, list):
            records = [row for row in payload if isinstance(row, dict)]
        else:
            records = flatten_dashboard(dataset.id, payload)
        return ExtractBatch(
            extract_id=uuid4().hex,
            iso="ercot",
            dataset_id=dataset.id,
            source=self.kind,
            extracted_at=utc_now(),
            source_uri=str(path),
            watermark=None,
            records=records,
            content_sha256=sha256_json(records),
        )

    def _path(self, dataset: DatasetSpec) -> Path:
        name = dataset.replay.fixture if dataset.replay else f"{dataset.id}.json"
        root = Path(self.settings.fixtures_path)
        if not root.is_absolute():
            root = self.settings.root / root
        return root / name
