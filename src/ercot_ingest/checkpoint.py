from __future__ import annotations

import json
from pathlib import Path

from ercot_ingest.clock import utc_now
from ercot_ingest.models import Checkpoint
from ercot_ingest.settings import Settings


class CheckpointStore:
    def __init__(self, settings: Settings):
        self.root = settings.resolve(settings.checkpoint_uri)
        if not str(self.root).startswith("/Volumes/"):
            self.root.mkdir(parents=True, exist_ok=True)

    def path_for(self, dataset_id: str) -> Path:
        return self.root / f"{dataset_id}.json"

    def load(self, dataset_id: str) -> Checkpoint:
        path = self.path_for(dataset_id)
        if not path.exists():
            return Checkpoint(dataset_id=dataset_id)
        return Checkpoint.model_validate_json(path.read_text(encoding="utf-8"))

    def save(self, checkpoint: Checkpoint) -> None:
        checkpoint.updated_at = utc_now()
        path = self.path_for(checkpoint.dataset_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(checkpoint.model_dump(mode="json"), indent=2),
            encoding="utf-8",
        )
        tmp.replace(path)
