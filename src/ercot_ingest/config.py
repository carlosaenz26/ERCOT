from __future__ import annotations

from pathlib import Path

import yaml

from ercot_ingest.models import Registry
from ercot_ingest.settings import Settings


def load_registry(settings: Settings | None = None) -> Registry:
    settings = settings or Settings()
    path = Path(settings.config_path)
    if not path.is_absolute():
        path = settings.root / path
    with path.open(encoding="utf-8") as handle:
        payload = yaml.safe_load(handle)
    return Registry.model_validate(payload)
