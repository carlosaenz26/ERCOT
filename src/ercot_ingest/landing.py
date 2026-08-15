from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from ercot_ingest.hashing import canonical_dumps
from ercot_ingest.models import ExtractBatch
from ercot_ingest.settings import Settings


class LandingWriter:
    """Append-only JSONL extracts partitioned for Auto Loader.

    Path contract:
      {landing}/iso={iso}/dataset={id}/dt={YYYY-MM-DD}/hour={HH}/{extract_id}.jsonl
    """

    def __init__(self, settings: Settings):
        self.root = settings.resolve(settings.landing_uri)
        if not str(self.root).startswith("/Volumes/"):
            self.root.mkdir(parents=True, exist_ok=True)

    def write(self, batch: ExtractBatch) -> Path:
        extracted = batch.extracted_at
        relative = (
            Path(f"iso={batch.iso}")
            / f"dataset={batch.dataset_id}"
            / f"dt={extracted.strftime('%Y-%m-%d')}"
            / f"hour={extracted.strftime('%H')}"
        )
        directory = self.root / relative
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{batch.extract_id}.jsonl"
        tmp = directory / f".{uuid4().hex}.tmp"
        with tmp.open("w", encoding="utf-8") as handle:
            for payload in batch.records:
                row = {
                    "extract_id": batch.extract_id,
                    "iso": batch.iso,
                    "dataset_id": batch.dataset_id,
                    "source": str(batch.source),
                    "extracted_at": batch.extracted_at.isoformat(),
                    "source_uri": batch.source_uri,
                    "watermark": batch.watermark,
                    "payload_json": canonical_dumps(payload),
                }
                handle.write(json.dumps(row, separators=(",", ":"), default=str))
                handle.write("\n")
        tmp.replace(path)
        return path
