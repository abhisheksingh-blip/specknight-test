"""Minimal Selling Partner API client: LWA token exchange, backoff and typed errors.

Credentials are read from the ``amazon-sp-api`` secret scope and are never logged:
a logging filter redacts registered secret values and token-bearing headers.
"""

from __future__ import annotations

import logging
import random
import re
import time
from typing import Any, Callable

import requests

SECRET_SCOPE = "amazon-sp-api"
LWA_TOKEN_URL = "https://api.amazon.com/auth/o2/token"
MAX_ATTEMPTS = 8
BACKOFF_BASE_SECONDS = 2.0
BACKOFF_MAX_SECONDS = 60.0
REQUEST_TIMEOUT_SECONDS = 60

logger = logging.getLogger(__name__)


class SpApiError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class CredentialError(SpApiError):
    """Refresh token or app credentials rejected; retrying will not help."""


class SourceUnavailableError(SpApiError):
    """SP-API kept throttling or failing after all retry attempts."""


class ReportFailedError(SpApiError):
    """Amazon reported a report as FATAL."""


_HEADER_PATTERN = re.compile(
    r"(?i)(authorization|x-amz-access-token|refresh_token|client_secret|access_token)(['\"]?\s*[:=]\s*['\"]?)[^\s,'\"}&]+"
)


class RedactingFilter(logging.Filter):
    """Replaces registered secret values and token-like key/value pairs in log records."""

    def __init__(self) -> None:
        super().__init__()
        self._secrets: set[str] = set()

    def register(self, value: str | None) -> None:
        if value and len(value) >= 4:
            self._secrets.add(value)

    def redact(self, text: str) -> str:
        for s in self._secrets:
            text = text.replace(s, "***")
        return _HEADER_PATTERN.sub(r"\1\2***", text)

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = self.redact(record.getMessage())
        record.args = ()
        return True


REDACTOR = RedactingFilter()
logger.addFilter(REDACTOR)


def _dbutils_secret(scope: str, key: str) -> str:
    from databricks.sdk.runtime import dbutils  # only available on Databricks

    return dbutils.secrets.get(scope=scope, key=key)


class SpApiClient:
    def __init__(
        self,
        account: str,
        region_endpoint: str,
        secrets_getter: Callable[[str, str], str] | None = None,
        session: Any = None,
        sleep: Callable[[float], None] = time.sleep,
        rand: Callable[[], float] = random.random,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.account = account
        self.endpoint = region_endpoint.rstrip("/")
        self._get_secret = secrets_getter or _dbutils_secret
        self._session = session or requests.Session()
        self._sleep = sleep
        self._rand = rand
        self._clock = clock
        self._token: str | None = None
        self._token_expires_at = 0.0

    # -- auth -------------------------------------------------------------------------

    def _secret(self, name: str) -> str:
        value = self._get_secret(SECRET_SCOPE, f"{self.account}-{name}")
        REDACTOR.register(value)
        return value

    def get_access_token(self) -> str:
        if self._token and self._clock() < self._token_expires_at - 60:
            return self._token
        data = {
            "grant_type": "refresh_token",
            "refresh_token": self._secret("refresh_token"),
            "client_id": self._secret("lwa_client_id"),
            "client_secret": self._secret("lwa_client_secret"),
        }
        try:
            resp = self._session.post(LWA_TOKEN_URL, data=data, timeout=REQUEST_TIMEOUT_SECONDS)
        except requests.RequestException as exc:
            raise SourceUnavailableError(f"LWA token endpoint unreachable: {type(exc).__name__}") from None
        if resp.status_code in (400, 401):
            error = _json_or_empty(resp).get("error", "")
            if resp.status_code == 401 or error in ("invalid_grant", "invalid_client", "unauthorized_client"):
                raise CredentialError(
                    f"SP-API refresh token for account {self.account} rejected – re-authorize", resp.status_code
                )
        if resp.status_code >= 400:
            raise SourceUnavailableError(f"LWA token exchange failed with HTTP {resp.status_code}", resp.status_code)
        body = resp.json()
        self._token = body["access_token"]
        REDACTOR.register(self._token)
        self._token_expires_at = self._clock() + float(body.get("expires_in", 3600))
        logger.info("Obtained SP-API access token for account %s", self.account)
        return self._token

    # -- requests ---------------------------------------------------------------------

    def _backoff(self, attempt: int, rate_limit: str | None) -> None:
        delay = min(BACKOFF_MAX_SECONDS, BACKOFF_BASE_SECONDS * (2**attempt)) * self._rand()
        if rate_limit:
            try:
                delay = max(delay, 1.0 / float(rate_limit))
            except (ValueError, ZeroDivisionError):
                pass
        self._sleep(delay)

    def request(self, method: str, path: str, params: dict | None = None, json: dict | None = None) -> dict:
        url = f"{self.endpoint}{path}"
        refreshed = False
        last_status: int | None = None
        for attempt in range(MAX_ATTEMPTS):
            headers = {"x-amz-access-token": self.get_access_token(), "accept": "application/json"}
            try:
                resp = self._session.request(
                    method, url, params=params, json=json, headers=headers, timeout=REQUEST_TIMEOUT_SECONDS
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                logger.warning("%s %s attempt %d failed: %s", method, path, attempt + 1, type(exc).__name__)
                last_status = None
                self._backoff(attempt, None)
                continue
            status = resp.status_code
            if status < 300:
                return _json_or_empty(resp)
            if status == 403 and not refreshed:
                # Access tokens can expire mid-run: refresh once, then treat 403 as a credential problem.
                refreshed = True
                self._token = None
                continue
            if status in (401, 403):
                raise CredentialError(
                    f"SP-API denied access for account {self.account} (HTTP {status}) – re-authorize the app", status
                )
            if status == 429 or status >= 500:
                last_status = status
                logger.warning("%s %s throttled/failed with HTTP %d (attempt %d)", method, path, status, attempt + 1)
                self._backoff(attempt, resp.headers.get("x-amzn-RateLimit-Limit"))
                continue
            raise SpApiError(f"{method} {path} failed with HTTP {status}: {_error_summary(resp)}", status)
        raise SourceUnavailableError(
            f"{method} {path} still failing after {MAX_ATTEMPTS} attempts (last HTTP {last_status})", last_status
        )

    def download(self, url: str) -> bytes:
        """Fetch a pre-signed report document URL (no SP-API auth header)."""
        for attempt in range(MAX_ATTEMPTS):
            try:
                resp = self._session.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
            except (requests.Timeout, requests.ConnectionError):
                self._backoff(attempt, None)
                continue
            if resp.status_code < 300:
                return resp.content
            if resp.status_code == 429 or resp.status_code >= 500:
                self._backoff(attempt, None)
                continue
            raise SpApiError(f"Report document download failed with HTTP {resp.status_code}", resp.status_code)
        raise SourceUnavailableError(f"Report document download still failing after {MAX_ATTEMPTS} attempts")


def _json_or_empty(resp: Any) -> dict:
    try:
        body = resp.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _error_summary(resp: Any) -> str:
    errors = _json_or_empty(resp).get("errors") or []
    if errors and isinstance(errors, list):
        return "; ".join(f"{e.get('code')}: {e.get('message')}" for e in errors if isinstance(e, dict))[:500]
    return "no error body"
