"""AC-11: prove an existing dashboard returns identical results before and after a deployment.

Read-only: reads the dashboard definition and runs each dataset query; never updates it.

    python tests/integration/dashboard_regression.py --capture baseline.json
    databricks bundle deploy -t <target>
    python tests/integration/dashboard_regression.py --compare baseline.json

Environment: DATABRICKS_CONFIG_PROFILE, DATABRICKS_WAREHOUSE_ID.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

DEFAULT_DASHBOARD_ID = "01f1e82454e910b7815284a7386ab138"


def dataset_queries(w, dashboard_id: str) -> dict[str, str]:
    dashboard = w.lakeview.get(dashboard_id)
    spec = json.loads(dashboard.serialized_dashboard or "{}")
    queries = {}
    for ds in spec.get("datasets", []):
        text = ds.get("query") or "".join(ds.get("queryLines", []))
        if text:
            queries[ds.get("name") or ds.get("displayName")] = text
    return queries


def fingerprint(w, warehouse_id: str, query: str) -> dict:
    from databricks.sdk.service.sql import Disposition, Format, StatementState

    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse_id, statement=query, wait_timeout="50s",
        disposition=Disposition.INLINE, format=Format.JSON_ARRAY,
    )
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"query failed: {resp.status.error}")
    rows = list(resp.result.data_array or []) if resp.result else []
    chunk = resp.result.next_chunk_index if resp.result else None
    while chunk is not None:
        part = w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
        rows.extend(part.data_array or [])
        chunk = part.next_chunk_index
    digest = hashlib.sha256("\n".join(sorted(json.dumps(r) for r in rows)).encode()).hexdigest()
    return {"row_count": len(rows), "sha256": digest}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--capture", metavar="FILE")
    mode.add_argument("--compare", metavar="FILE")
    p.add_argument("--dashboard-id", default=DEFAULT_DASHBOARD_ID)
    a = p.parse_args(argv)

    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    warehouse_id = os.environ["DATABRICKS_WAREHOUSE_ID"]
    current = {name: fingerprint(w, warehouse_id, q) for name, q in dataset_queries(w, a.dashboard_id).items()}
    if a.capture:
        with open(a.capture, "w", encoding="utf-8") as fh:
            json.dump(current, fh, indent=2, sort_keys=True)
        print(f"Captured {len(current)} datasets to {a.capture}")
        return 0
    with open(a.compare, encoding="utf-8") as fh:
        baseline = json.load(fh)
    diffs = {k: (baseline.get(k), current.get(k)) for k in set(baseline) | set(current) if baseline.get(k) != current.get(k)}
    for name, (before, after) in sorted(diffs.items()):
        print(f"DIFF {name}: before={before} after={after}")
    print("Identical" if not diffs else f"{len(diffs)} dataset(s) differ")
    return 1 if diffs else 0


if __name__ == "__main__":
    sys.exit(main())
