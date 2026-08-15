from __future__ import annotations

from pathlib import Path

import pytest

from ercot_ingest.settings import Settings


@pytest.fixture
def repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


@pytest.fixture
def settings(tmp_path: Path, repo_root: Path) -> Settings:
    return Settings(
        root=repo_root,
        landing_uri=str(tmp_path / "landing"),
        checkpoint_uri=str(tmp_path / "checkpoints"),
        config_path=str(repo_root / "conf" / "datasets.yml"),
        fixtures_path=str(repo_root / "tests" / "fixtures"),
        source_mode="replay",
    )
