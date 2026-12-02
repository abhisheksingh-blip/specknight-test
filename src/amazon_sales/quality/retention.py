"""PII retention (task ``purge_expired_pii``): null tagged PII after the retention period.

Covers the bronze tables and the normalized landing files they are loaded from (a full
refresh replays those files). Original files are written with PII already redacted.
Silver reads bronze with ``skipChangeCommits`` and Auto Loader ignores rewritten files
(``cloudFiles.allowOverwrites`` is off), so neither change is re-streamed.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import time
from typing import Any

from amazon_sales import schemas

logger = logging.getLogger("amazon_sales.quality")


def purge_statements(catalog: str, raw: str, days: int) -> list[str]:
    if int(days) < 1:
        raise ValueError("retention days must be >= 1")
    stmts = []
    for dataset in schemas.BRONZE_TABLES:
        for col in schemas.bronze_columns(dataset):
            if col.pii:
                stmts.append(
                    f"UPDATE {catalog}.{raw}.bronze_{dataset} SET {col.name} = NULL "
                    f"WHERE _ingested_at < current_timestamp() - INTERVAL {int(days)} DAYS "
                    f"AND {col.name} IS NOT NULL"
                )
    return stmts


def _null_pii(path: str, pii: list[str], scratch: str) -> bool:
    with open(path, encoding="utf-8") as fh:
        rows = [json.loads(line) for line in fh if line.strip()]
    if not any(row.get(c) is not None for row in rows for c in pii):
        return False
    tmp = os.path.join(scratch, os.path.basename(path))
    with open(tmp, "w", encoding="utf-8") as fh:
        for row in rows:
            row.update({c: None for c in pii if c in row})
            fh.write(json.dumps(row, sort_keys=True) + "\n")
    os.replace(tmp, path)
    return True


def purge_landing_files(landing_root: str, days: int, now: float | None = None) -> int:
    """Null PII fields in normalized landing files older than ``days``; returns files rewritten."""
    if int(days) < 1:
        raise ValueError("retention days must be >= 1")
    cutoff = (now or time.time()) - int(days) * 86400
    root = landing_root.rstrip("/")
    # Scratch space under _staging, which the pipeline never reads.
    scratch = os.path.join(root, "_staging", "_purge")
    rewritten = 0
    for dataset in schemas.BRONZE_TABLES:
        pii = [c.name for c in schemas.bronze_source_columns(dataset) if c.pii]
        if not pii:
            continue
        for dirpath, _, files in os.walk(os.path.join(root, "normalized", dataset)):
            for name in sorted(files):
                path = os.path.join(dirpath, name)
                if name.endswith(".jsonl") and os.path.getmtime(path) < cutoff:
                    os.makedirs(scratch, exist_ok=True)
                    rewritten += _null_pii(path, pii, scratch)
    logger.info("Nulled PII in %d landing files older than %d days", rewritten, int(days))
    return rewritten


def purge_expired_pii(spark: Any, catalog: str, raw: str, days: int, landing_root: str | None = None) -> None:
    for stmt in purge_statements(catalog, raw, days):
        result = spark.sql(stmt).collect()
        affected = result[0][0] if result else 0
        logger.info("%s -> %s rows", stmt.split(" SET ")[0], affected)
    purge_landing_files(landing_root or f"/Volumes/{catalog}/{raw}/landing", days)


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description="Purge Amazon PII older than the retention period")
    p.add_argument("--catalog", required=True)
    p.add_argument("--raw-schema", default="raw")
    p.add_argument("--job-run-id", default="")
    p.add_argument("--pii-retention-days", type=int, default=365)
    p.add_argument("--landing-root", default="", help="defaults to /Volumes/<catalog>/<raw_schema>/landing")
    a = p.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    purge_expired_pii(spark, a.catalog, a.raw_schema, a.pii_retention_days, a.landing_root)
