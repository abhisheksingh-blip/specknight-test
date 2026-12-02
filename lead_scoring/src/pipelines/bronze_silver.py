"""Lakeflow pipeline lead_scoring_bronze_silver: Auto Loader bronze, silver and silver rejects (TES-1).

Configuration keys (resources/lead_scoring.pipeline.yml): lead_scoring.catalog,
lead_scoring.source_path, lead_scoring.config_dir. The pipeline root_path (src/) puts the
lead_scoring package on the import path.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from lead_scoring import config, standardize

CATALOG = spark.conf.get("lead_scoring.catalog")  # noqa: F821 - `spark` is provided by the pipeline runtime
config.assert_target_catalog(CATALOG)
SOURCE_PATH = spark.conf.get("lead_scoring.source_path")  # noqa: F821
CONFIG_DIR = spark.conf.get("lead_scoring.config_dir")  # noqa: F821
COLUMN_MAP = config.load_column_map(f"{CONFIG_DIR}/source_column_map.yml")
RULES = config.load_scoring_rules(f"{CONFIG_DIR}/scoring_rules.yml")


def _bronze_names(columns: list[str]) -> list[tuple[str, str]]:
    """(source column, snake_case name) for every CSV column; collisions get a numeric suffix."""
    seen: set[str] = set(standardize.BRONZE_METADATA)
    out = []
    for c in columns:
        if c == "_rescued_data":
            continue
        name, i = standardize.snake_case(c), 2
        while name in seen:
            name, i = f"{standardize.snake_case(c)}_{i}", i + 1
        seen.add(name)
        out.append((c, name))
    return out


@dp.table(
    name="bronze_leads_raw",
    comment="Bronze: one row per data row of the source CSV, original string values, with source file and load time.",
    table_properties={"quality": "bronze"},
)
def bronze_leads_raw():
    raw = (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("multiLine", "true")
        .option("escape", '"')
        .option("rescuedDataColumn", "_rescued_data")
        .load(SOURCE_PATH)
    )
    names = _bronze_names(raw.columns)
    source_cols = [F.col(f"`{c}`").alias(n) for c, n in names]
    row_hash = F.sha2(F.concat_ws("\u0001", *[F.coalesce(F.col(f"`{c}`"), F.lit("")) for c, _ in names]), 256)
    return raw.select(
        *source_cols,
        F.col("_rescued_data"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modification_time"),
        F.current_timestamp().alias("_ingested_at"),
        row_hash.alias("_row_hash"),
    )


@dp.temporary_view(name="silver_leads_validated")
def silver_leads_validated():
    return standardize.validate_leads(spark.read.table("bronze_leads_raw"), COLUMN_MAP, RULES)  # noqa: F821


@dp.materialized_view(
    name="silver_leads",
    comment="Silver: one row per lead_key; standardised text, normalised domain, derived seniority, function and website flag.",
    schema=standardize.silver_schema_ddl(),
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail({"lead_key_not_null": "lead_key IS NOT NULL"})
def silver_leads():
    return standardize.silver_rows(spark.read.table("silver_leads_validated"))  # noqa: F821


@dp.materialized_view(
    name="silver_leads_rejected",
    comment="Silver rejects: bronze rows excluded from silver (missing key, unparseable value, rescued data or "
    "duplicate key) with original values and reject_reason.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail({"reject_reason_set": "reject_reason IS NOT NULL"})
def silver_leads_rejected():
    return standardize.rejected_rows(spark.read.table("silver_leads_validated"))  # noqa: F821
