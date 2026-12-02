"""Extract run log over ``<catalog>.<raw_schema>.extract_runs`` (watermarks and lineage, AC-10).

A watermark only counts extracts from job runs whose landing files were promoted, so a
run that failed before ``promote_landing`` is re-extracted by the next run (AC-7).
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Protocol

EXTRACT_RUNS_COLUMNS: tuple[tuple[str, str], ...] = (
    ("extract_run_id", "string"),
    ("job_run_id", "string"),
    ("dataset", "string"),
    ("seller_account", "string"),
    ("marketplace_id", "string"),
    ("report_type", "string"),
    ("report_id", "string"),
    ("data_start_time", "timestamp"),
    ("data_end_time", "timestamp"),
    ("status", "string"),
    ("record_count", "bigint"),
    ("original_file_path", "string"),
    ("normalized_file_path", "string"),
    ("started_at", "timestamp"),
    ("finished_at", "timestamp"),
    ("error_message", "string"),
    ("unexpected_fields", "string"),
)

STATUSES = ("SUCCEEDED", "FAILED", "NO_DATA")
PROMOTE_DATASET = "_promote"


class RunLog(Protocol):
    def record(self, row: dict[str, Any]) -> None: ...

    def watermark(self, dataset: str, account: str, marketplace_id: str | None) -> datetime | None: ...


def make_row(**fields: Any) -> dict[str, Any]:
    names = {n for n, _ in EXTRACT_RUNS_COLUMNS}
    unknown = set(fields) - names
    if unknown:
        raise ValueError(f"Unknown extract_runs columns {sorted(unknown)}")
    if fields.get("status") not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    for required in ("extract_run_id", "dataset", "seller_account"):
        if not fields.get(required):
            raise ValueError(f"{required} is required")
    row = {n: fields.get(n) for n, _ in EXTRACT_RUNS_COLUMNS}
    if row["error_message"]:
        row["error_message"] = str(row["error_message"])[:2000]
    row["finished_at"] = row["finished_at"] or datetime.now(timezone.utc)
    return row


def record_extract(run_log: RunLog, **fields: Any) -> dict[str, Any]:
    row = make_row(**fields)
    run_log.record(row)
    return row


class InMemoryRunLog:
    """Test double and local fallback."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def record(self, row: dict[str, Any]) -> None:
        self.rows.append(row)

    def watermark(self, dataset: str, account: str, marketplace_id: str | None) -> datetime | None:
        promoted = {
            r["job_run_id"] for r in self.rows if r["dataset"] == PROMOTE_DATASET and r["status"] == "SUCCEEDED"
        }
        ends = [
            r["data_end_time"]
            for r in self.rows
            if r["dataset"] == dataset
            and r["seller_account"] == account
            and r["marketplace_id"] == marketplace_id
            and r["status"] in ("SUCCEEDED", "NO_DATA")
            and r["job_run_id"] in promoted
            and r["data_end_time"] is not None
        ]
        return max(ends) if ends else None


class SparkRunLog:
    def __init__(self, spark: Any, table: str):
        self.spark = spark
        self.table = table

    def record(self, row: dict[str, Any]) -> None:
        schema = ", ".join(f"{n} {t}" for n, t in EXTRACT_RUNS_COLUMNS)
        df = self.spark.createDataFrame([tuple(row[n] for n, _ in EXTRACT_RUNS_COLUMNS)], schema=schema)
        # mergeSchema: adds columns introduced after the table was created (e.g. unexpected_fields).
        df.write.mode("append").option("mergeSchema", "true").saveAsTable(self.table)

    def watermark(self, dataset: str, account: str, marketplace_id: str | None) -> datetime | None:
        result = self.spark.sql(
            """
            SELECT max(data_end_time) AS wm FROM IDENTIFIER(:tbl)
            WHERE dataset = :dataset AND seller_account = :account
              AND marketplace_id <=> :marketplace
              AND status IN ('SUCCEEDED', 'NO_DATA')
              AND job_run_id IN (
                SELECT job_run_id FROM IDENTIFIER(:tbl)
                WHERE dataset = :promote AND status = 'SUCCEEDED')
            """,
            args={
                "tbl": self.table,
                "dataset": dataset,
                "account": account,
                "marketplace": marketplace_id,
                "promote": PROMOTE_DATASET,
            },
        ).collect()
        wm = result[0]["wm"] if result else None
        if wm is not None and wm.tzinfo is None:
            wm = wm.replace(tzinfo=timezone.utc)
        return wm
