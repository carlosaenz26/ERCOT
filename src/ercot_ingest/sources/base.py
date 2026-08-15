from __future__ import annotations

from abc import ABC, abstractmethod

from ercot_ingest.models import Checkpoint, DatasetSpec, ExtractBatch, SourceKind


class SourceAdapter(ABC):
    kind: SourceKind

    @abstractmethod
    def available(self, dataset: DatasetSpec) -> bool:
        raise NotImplementedError

    @abstractmethod
    def fetch(
        self,
        dataset: DatasetSpec,
        checkpoint: Checkpoint,
        *,
        start: str | None = None,
        end: str | None = None,
    ) -> ExtractBatch:
        raise NotImplementedError
