from __future__ import annotations

import time

from ercot_ingest.http_client import HttpClient, HttpError
from ercot_ingest.settings import Settings

TOKEN_TTL_SECONDS = 3500


class PubApiAuth:
    """ERCOT Public API uses Azure B2C ROPC + a subscription key on every call."""

    def __init__(self, settings: Settings, http: HttpClient):
        self.settings = settings
        self.http = http
        self._token: str | None = None
        self._expires_at: float = 0.0

    def headers(self) -> dict[str, str]:
        if not self.settings.has_pubapi_credentials():
            raise HttpError(
                "ERCOT Public API credentials are missing. "
                "Set ERCOT_API_USERNAME, ERCOT_API_PASSWORD, "
                "and ERCOT_PUBLIC_API_SUBSCRIPTION_KEY."
            )
        self._refresh_if_needed()
        return {
            "Authorization": f"Bearer {self._token}",
            "Ocp-Apim-Subscription-Key": self.settings.public_api_subscription_key or "",
        }

    def _refresh_if_needed(self) -> None:
        if self._token and time.time() < self._expires_at:
            return
        payload = {
            "grant_type": "password",
            "username": self.settings.api_username,
            "password": self.settings.api_password,
            "response_type": "id_token",
            "scope": f"openid {self.settings.pubapi_client_id} offline_access",
            "client_id": self.settings.pubapi_client_id,
        }
        response = self.http.request("POST", self.settings.pubapi_token_url, data=payload)
        if response.status_code >= 400:
            raise HttpError(
                f"ERCOT token request failed ({response.status_code}): {response.text[:300]}",
                status_code=response.status_code,
            )
        body = response.json()
        token = body.get("id_token")
        if not token:
            raise HttpError(f"ERCOT token response missing id_token: {body}")
        self._token = token
        self._expires_at = time.time() + TOKEN_TTL_SECONDS
