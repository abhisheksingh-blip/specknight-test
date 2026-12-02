"""Helpers for integration tests against the deployed ``dev`` bundle target.

Environment:
  AMAZON_SALES_INTEGRATION=1      opt in (otherwise every integration test is skipped)
  DATABRICKS_CONFIG_PROFILE       CLI/SDK profile of the dev workspace
  DATABRICKS_WAREHOUSE_ID         SQL warehouse for assertions
  DATABRICKS_NON_PII_PROFILE      optional: profile of a reader outside the PII group (AC-9)
"""

from __future__ import annotations

import io
import json
import os
import subprocess
from typing import Any

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
ENABLED = os.environ.get("AMAZON_SALES_INTEGRATION") == "1"
SKIP_REASON = "set AMAZON_SALES_INTEGRATION=1, DATABRICKS_CONFIG_PROFILE and DATABRICKS_WAREHOUSE_ID"


def run(cmd: list[str]) -> str:
    result = subprocess.run(cmd, cwd=REPO, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise AssertionError(f"{' '.join(cmd)} failed:\n{result.stderr[-4000:]}")
    return result.stdout


def bundle_names(target: str = "dev") -> dict[str, str]:
    summary = json.loads(run(["databricks", "bundle", "summary", "-t", target, "-o", "json"]))
    schemas = summary["resources"]["schemas"]
    catalog = summary["variables"]["catalog"]["value"]
    return {
        "catalog": catalog,
        "raw": schemas["raw"]["name"],
        "curated": schemas["curated"]["name"],
        "reporting": schemas["reporting"]["name"],
    }


class Workspace:
    def __init__(self, profile: str | None = None):
        from databricks.sdk import WorkspaceClient

        self.w = WorkspaceClient(profile=profile or os.environ.get("DATABRICKS_CONFIG_PROFILE"))
        self.warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]

    def sql(self, statement: str, params: dict[str, str] | None = None) -> list[list[Any]]:
        from databricks.sdk.service.sql import StatementParameterListItem, StatementState

        resp = self.w.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=statement,
            parameters=[StatementParameterListItem(name=k, value=v) for k, v in (params or {}).items()],
            wait_timeout="50s",
        )
        if resp.status.state != StatementState.SUCCEEDED:
            raise AssertionError(f"{statement}\n-> {resp.status.state}: {resp.status.error}")
        return resp.result.data_array or [] if resp.result else []

    def scalar(self, statement: str, params: dict[str, str] | None = None) -> Any:
        rows = self.sql(statement, params)
        return rows[0][0] if rows else None

    def upload(self, path: str, data: bytes) -> None:
        self.w.files.upload(path, io.BytesIO(data), overwrite=True)

    def exists(self, path: str) -> bool:
        try:
            self.w.files.get_metadata(path)
            return True
        except Exception:
            return False
