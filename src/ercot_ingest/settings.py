from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from ercot_ingest.models import SourceKind


def repo_root() -> Path:
    here = Path(__file__).resolve()
    for candidate in here.parents:
        if (candidate / "conf" / "datasets.yml").exists():
            return candidate
    return Path.cwd()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ERCOT_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    api_username: str | None = None
    api_password: str | None = None
    public_api_subscription_key: str | None = None
    esr_api_subscription_key: str | None = None

    source_mode: SourceKind = SourceKind.AUTO
    landing_uri: str = "data/landing"
    checkpoint_uri: str = "data/checkpoints"
    config_path: str = "conf/datasets.yml"
    fixtures_path: str = "tests/fixtures"

    http_timeout_seconds: float = 30.0
    max_retries: int = 4
    retry_backoff_seconds: float = 0.8
    user_agent: str = "engie-ercot-bess-ingest/0.1"

    catalog: str = "engie_ercot"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"

    pubapi_base_url: str = "https://api.ercot.com/api/public-reports"
    pubapi_token_url: str = (
        "https://ercotb2c.b2clogin.com/ercotb2c.onmicrosoft.com/"
        "B2C_1_PUBAPI-ROPC-FLOW/oauth2/v2.0/token"
    )
    pubapi_client_id: str = "fec253ea-0d06-4272-a5e6-b478baeecd70"

    root: Path = Field(default_factory=repo_root)

    def resolve(self, uri: str) -> Path:
        path = Path(uri)
        if path.is_absolute() or uri.startswith("/Volumes/"):
            return path
        return (self.root / path).resolve()

    def has_pubapi_credentials(self) -> bool:
        return bool(self.api_username and self.api_password and self.public_api_subscription_key)
