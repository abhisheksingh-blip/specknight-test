"""Shared test doubles: fake HTTP session, scripted SP-API client and optional local Spark."""

from __future__ import annotations

import json
import os
import unittest
from typing import Any

FIXTURES = os.path.join(os.path.dirname(__file__), "..", "fixtures")


def fixture_path(*parts: str) -> str:
    return os.path.join(FIXTURES, *parts)


def load_json(*parts: str) -> Any:
    with open(fixture_path(*parts), encoding="utf-8") as fh:
        return json.load(fh)


def load_bytes(*parts: str) -> bytes:
    with open(fixture_path(*parts), "rb") as fh:
        return fh.read()


class FakeResponse:
    def __init__(self, status_code: int = 200, body: Any = None, headers: dict | None = None, content: bytes = b""):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content

    def json(self) -> Any:
        if self._body is None:
            raise ValueError("no json")
        return self._body


class FakeSession:
    """Returns queued responses; records calls."""

    def __init__(self, token_responses=None, responses=None, downloads=None):
        self.token_responses = list(token_responses or [FakeResponse(200, {"access_token": "Atza|tok-123456", "expires_in": 3600})])
        self.responses = list(responses or [])
        self.downloads = list(downloads or [])
        self.calls: list[tuple] = []

    def post(self, url, data=None, timeout=None):
        self.calls.append(("POST", url, data))
        return self.token_responses.pop(0) if len(self.token_responses) > 1 else self.token_responses[0]

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        self.calls.append((method, url, params, headers))
        return self.responses.pop(0)

    def get(self, url, timeout=None):
        self.calls.append(("GET", url))
        return self.downloads.pop(0)


class ScriptedClient:
    """Stands in for SpApiClient: maps (method, path) to a list of responses (or exceptions)."""

    def __init__(self, routes: dict[tuple[str, str], list[Any]], downloads: dict[str, bytes] | None = None):
        self.routes = {k: list(v) for k, v in routes.items()}
        self.downloads = downloads or {}
        self.calls: list[tuple] = []

    def request(self, method, path, params=None, json=None):
        self.calls.append((method, path, params, json))
        queue = self.routes[(method, path)]
        result = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(result, Exception):
            raise result
        return result

    def download(self, url):
        return self.downloads[url]


_SPARK: Any = None
_SPARK_ERROR: str | None = None


def local_spark():
    """A local SparkSession, or None when only Spark Connect (databricks-connect) is installed."""
    global _SPARK, _SPARK_ERROR
    if _SPARK is None and _SPARK_ERROR is None:
        try:
            from pyspark.sql import SparkSession

            _SPARK = (
                SparkSession.builder.master("local[1]")
                .appName("amazon-sales-tests")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.shuffle.partitions", "1")
                .config("spark.ui.enabled", "false")
                .getOrCreate()
            )
        except Exception as exc:  # pragma: no cover - environment dependent
            _SPARK_ERROR = f"local Spark unavailable: {type(exc).__name__}"
    return _SPARK


def require_spark(testcase) -> Any:
    """Local Spark or skip; ``testcase`` may be an instance or the class (from ``setUpClass``)."""
    spark = local_spark()
    if spark is None:
        raise unittest.SkipTest(_SPARK_ERROR or "local Spark unavailable")
    return spark
