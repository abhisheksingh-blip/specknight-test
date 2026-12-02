"""Post-load checks (task ``quality_checks``): counts, freshness and schema drift.

Writes one ``load_audit`` row per dataset and fails the task (so the job alerts its
owners) on schema drift, stale data or extracted != loaded + rejected (AC-6, AC-7, AC-8).
Schema drift is either a source field the extractor does not know (``extract_runs.
unexpected_fields``) or a bronze row with ``_rescued_data``.
"""

from __future__ import annotations

import argparse
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from amazon_sales import schemas
from amazon_sales.extract import marketplaces
from amazon_sales.quality import governance

logger = logging.getLogger("amazon_sales.quality")

# Watermark dataset used for freshness: settlement is refreshed by listing its reports.
FRESHNESS_DATASET = {"settlement": "settlement_list"}

# Curated business key per dataset as (bronze column, curated column). Returns use the
# return_id computed by the silver projection. SCD1 collapses repeated keys of one run into
# one curated row, so loaded counts this run's bronze rows whose key is in the target.
BUSINESS_KEYS = {
    "order_lines": [("amazon_order_id", "amazon_order_id"), ("order_item_id", "order_item_id")],
    "settlement": [("settlement_id", "settlement_id"), ("_line_number", "line_number")],
    "listings": [("_marketplace_id", "marketplace_id"), ("seller_sku", "seller_sku")],
    "returns_fba": [("return_id", "return_id")],
    "returns_mfn": [("return_id", "return_id")],
}


class QualityCheckFailed(Exception):
    pass


@dataclass
class DatasetCounts:
    dataset: str
    target_table: str
    extracted: int
    loaded: int
    rejected: int
    rescued: int
    max_source_timestamp: datetime | None
    max_updated_at: datetime | None
    unexpected_fields: tuple[str, ...] = ()


def evaluate(c: DatasetCounts, now: datetime, freshness_max_hours: float) -> list[str]:
    """Failure messages for one dataset; empty means PASSED."""
    failures = []
    if c.unexpected_fields:
        failures.append(
            f"schema drift: the {c.dataset} source has fields not on the allowlist: {', '.join(c.unexpected_fields)}"
        )
    if c.rescued > 0:
        failures.append(
            f"schema drift: {c.rescued} rows of this run have unexpected fields in bronze_{c.dataset}._rescued_data"
        )
    if c.max_source_timestamp is None:
        failures.append(f"stale: no successful extract of {c.dataset} has been promoted yet")
    elif now - c.max_source_timestamp > timedelta(hours=freshness_max_hours):
        failures.append(
            f"stale: last successful extract of {c.dataset} finished {c.max_source_timestamp.isoformat()}, "
            f"older than {freshness_max_hours}h"
        )
    if c.extracted != c.loaded + c.rejected:
        failures.append(
            f"count mismatch: extracted {c.extracted} != loaded {c.loaded} + rejected {c.rejected} into {c.target_table}"
        )
    return failures


def _utc(ts: datetime | None) -> datetime | None:
    if ts is not None and ts.tzinfo is None:
        return ts.replace(tzinfo=timezone.utc)
    return ts


def latest_attempts(rows: list[dict]) -> list[dict]:
    """The last logged attempt per extract_run_id.

    A retried task re-runs its extracts under the same IDs and overwrites their staged files,
    so only the latest attempt describes what was promoted.
    """
    floor = datetime.min.replace(tzinfo=timezone.utc)
    latest: dict[str, dict] = {}
    for row in rows:
        prev = latest.get(row["extract_run_id"])
        if prev is None or (_utc(row["finished_at"]) or floor) >= (_utc(prev["finished_at"]) or floor):
            latest[row["extract_run_id"]] = row
    return list(latest.values())


def _split_fields(value: str | None) -> list[str]:
    return [f.strip() for f in (value or "").split(",") if f.strip()]


def _bronze_keys(dataset: str, bronze: Any) -> Any:
    from pyspark.sql import functions as F

    from amazon_sales import transforms

    if dataset == "returns_fba":
        bronze = transforms.project_returns_fba(bronze)
    elif dataset == "returns_mfn":
        bronze = transforms.project_returns_mfn(bronze)
    return bronze.select(*[F.col(src).alias(dst) for src, dst in BUSINESS_KEYS[dataset]])


def collect_counts(spark: Any, catalog: str, raw: str, curated: str, job_run_id: str, dataset: str) -> DatasetCounts:
    from pyspark.sql import functions as F

    extract_runs = spark.table(f"{catalog}.{raw}.extract_runs")
    attempts = (
        extract_runs.filter((F.col("job_run_id") == job_run_id) & (F.col("dataset") == dataset))
        .select("extract_run_id", "status", "record_count", "finished_at", "unexpected_fields")
        .collect()
    )
    succeeded = [r for r in latest_attempts([a.asDict() for a in attempts]) if r["status"] == "SUCCEEDED"]
    extracted = sum(r["record_count"] or 0 for r in succeeded)
    unexpected = tuple(sorted({f for r in succeeded for f in _split_fields(r["unexpected_fields"])}))
    run_ids = spark.createDataFrame([(r["extract_run_id"],) for r in succeeded], "_extract_run_id string")

    schema_key, table = schemas.DATASET_TARGETS[dataset]
    target = f"{catalog}.{curated if schema_key == 'curated' else raw}.{table}"
    target_df = spark.table(target)
    bronze = spark.table(f"{catalog}.{raw}.bronze_{dataset}").join(run_ids, "_extract_run_id", "left_semi")
    rejected = (
        spark.table(f"{catalog}.{raw}.quarantine").filter(F.col("source_dataset") == dataset)
        .join(run_ids, "_extract_run_id", "left_semi").count()
    )
    rescued = bronze.filter(F.col("_rescued_data").isNotNull()).count()
    if schema_key == "raw":
        loaded = bronze.count() - rejected  # the bronze target also holds the rows that were quarantined
    else:
        key_cols = [dst for _, dst in BUSINESS_KEYS[dataset]]
        run_keys = target_df.join(run_ids, "_extract_run_id", "left_semi").select(*key_cols).distinct()
        loaded = _bronze_keys(dataset, bronze).join(run_keys, key_cols, "left_semi").count()
    updated_col = "_updated_at" if "_updated_at" in target_df.columns else "_ingested_at"
    max_updated = target_df.agg(F.max(updated_col)).first()[0]

    promoted = extract_runs.filter("dataset = '_promote' AND status = 'SUCCEEDED'").select("job_run_id")
    freshness_ds = FRESHNESS_DATASET.get(dataset, dataset)
    max_source = (
        extract_runs.filter((F.col("dataset") == freshness_ds) & F.col("status").isin("SUCCEEDED", "NO_DATA"))
        .join(promoted, "job_run_id", "left_semi")
        .agg(F.max("finished_at"))
        .first()[0]
    )
    return DatasetCounts(dataset, target, int(extracted), loaded, rejected, rescued, _utc(max_source),
                         _utc(max_updated), unexpected)


def run_checks(spark: Any, catalog: str, raw: str, curated: str, job_run_id: str, datasets: list[str],
               freshness_max_hours: float, now: datetime | None = None) -> list[str]:
    now = now or datetime.now(timezone.utc)
    audit_rows, all_failures = [], []
    for dataset in datasets:
        counts = collect_counts(spark, catalog, raw, curated, job_run_id, dataset)
        failures = evaluate(counts, now, freshness_max_hours)
        all_failures.extend(failures)
        logger.info(
            "%s: extracted=%d loaded=%d rejected=%d rescued=%d -> %s",
            dataset, counts.extracted, counts.loaded, counts.rejected, counts.rescued,
            "FAILED" if failures else "PASSED",
        )
        audit_rows.append((
            job_run_id, dataset, counts.target_table, counts.extracted, counts.loaded, counts.rejected,
            counts.rescued, counts.max_source_timestamp, counts.max_updated_at,
            "FAILED" if failures else "PASSED", "; ".join(failures) or None, now,
        ))
    schema = ", ".join(f"{c.name} {c.type}" for c in schemas.LOAD_AUDIT)
    spark.createDataFrame(audit_rows, schema=schema).write.mode("append").saveAsTable(f"{catalog}.{raw}.load_audit")
    return all_failures


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(description="Amazon load audit, freshness and drift checks")
    p.add_argument("--catalog", required=True)
    p.add_argument("--raw-schema", default="raw")
    p.add_argument("--curated-schema", default="curated")
    p.add_argument("--reporting-schema", default="reporting")
    p.add_argument("--job-run-id", required=True)
    p.add_argument("--freshness-max-hours", type=float, default=30)
    p.add_argument("--datasets", default=",".join(schemas.DATASET_TARGETS))
    a = p.parse_args(argv)

    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    governance.apply_tags(spark, a.catalog, a.raw_schema, a.curated_schema, a.reporting_schema)
    datasets = [d for d in marketplaces.parse_ids(a.datasets) if d in schemas.DATASET_TARGETS]
    failures = run_checks(spark, a.catalog, a.raw_schema, a.curated_schema, a.job_run_id, datasets,
                          a.freshness_max_hours)
    if failures:
        raise QualityCheckFailed("Amazon load checks failed: " + " | ".join(failures))
    logger.info("All load checks passed for job run %s", a.job_run_id)
