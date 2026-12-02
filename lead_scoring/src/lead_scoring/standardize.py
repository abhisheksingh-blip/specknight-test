"""Silver standardisation: cleaning, domain normalisation, lead key and reject routing.

Pure PySpark Column/DataFrame functions; the pipeline (src/pipelines/bronze_silver.py) is a
thin wrapper around :func:`validate_leads` so the routing is unit tested.
"""

from __future__ import annotations

import re
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from lead_scoring import features, notes

DOMAIN_PATTERN = r"^[a-z0-9-]+(\.[a-z0-9-]+)*\.[a-z]{2,}$"
INTEGER_PATTERN = r"^[0-9][0-9,]*$"
INTEGER_RANGE_PATTERN = r"^[0-9][0-9,]*(\s*-\s*[0-9][0-9,]*|\s*\+)?$"
BRONZE_METADATA = ("_rescued_data", "_source_file", "_file_modification_time", "_ingested_at", "_row_hash")

# Silver columns, types, nullability and comments (the DDL of silver_leads, AC-11).
SILVER_COLUMNS = (
    ("lead_key", "STRING NOT NULL", "Lead identifier: source lead_id, else sha2 of email, else sha2 of name|domain"),
    ("source_lead_id", "STRING", "Lead identifier from the source file"),
    ("full_name", "STRING", "Contact name, title case (PII)"),
    ("email", "STRING", "Contact e-mail, lower case (PII)"),
    ("phone", "STRING", "Contact phone (PII)"),
    ("job_title", "STRING", "Job title, trimmed"),
    ("seniority_level", "STRING NOT NULL", "C-level, VP, Director, Manager, Individual contributor or Unknown"),
    ("job_function", "STRING NOT NULL", "Job function derived from the title, Unknown when not recognised"),
    ("company_name", "STRING", "Company name, trimmed"),
    ("company_domain", "STRING", "Company website normalised to a bare domain; NULL when invalid"),
    ("has_valid_website", "BOOLEAN NOT NULL", "True when the lead has a valid, non free-mail company domain"),
    ("industry", "STRING", "Industry, title case"),
    ("company_size", "STRING", "Company size as received"),
    ("company_size_band", "STRING NOT NULL", "Employee-count band derived from company_size, Unknown when missing"),
    ("revenue", "STRING", "Company revenue as received"),
    ("country", "STRING", "Country, title case"),
    ("notes", "STRING", "Free-text notes, trimmed"),
    ("notes_hash", "STRING NOT NULL", "sha2-256 of the notes (empty string when blank); keys the stored notes signal"),
    ("_source_file", "STRING NOT NULL", "Source CSV file in the landing volume"),
    ("_ingested_at", "TIMESTAMP NOT NULL", "Bronze load time"),
)
SILVER_COLUMN_NAMES = tuple(c[0] for c in SILVER_COLUMNS)
REJECT_REASONS = ("missing_key", "unparseable_value", "rescued_data_present", "duplicate_key")


def snake_case(header: str) -> str:
    """CSV header -> bronze column name: 'Job Title' -> 'job_title', 'Phone 1' -> 'phone_1'."""
    name = re.sub(r"[^0-9a-zA-Z]+", "_", header.strip()).strip("_").lower()
    return name or "column"


def clean_text(col: Column, case: str = "none") -> Column:
    """Trim, collapse internal whitespace, blank -> NULL, then apply ``case``."""
    cleaned = F.trim(F.regexp_replace(col, r"\s+", " "))
    cased = {"title": F.initcap(cleaned), "lower": F.lower(cleaned), "upper": F.upper(cleaned), "none": cleaned}[case]
    return F.when(cleaned != "", cased)


def clean_notes(col: Column) -> Column:
    """Trim notes but keep line breaks; blank -> NULL."""
    cleaned = F.trim(col)
    return F.when(cleaned != "", cleaned)


def normalise_domain(col: Column) -> Column:
    """'HTTPS://www.Acme.com/about' -> 'acme.com'; invalid or blank -> NULL."""
    d = F.lower(F.trim(col))
    d = F.regexp_replace(d, r"^[a-z][a-z0-9+.-]*://", "")
    d = F.regexp_replace(d, r"^[^@/]*@", "")  # user-info or a pasted e-mail address
    d = F.regexp_replace(d, r"[/?#].*$", "")
    d = F.regexp_replace(d, r":[0-9]*$", "")
    d = F.regexp_replace(d, r"^www\.", "")
    d = F.regexp_replace(d, r"\.$", "")
    return F.when(d.rlike(DOMAIN_PATTERN), d)


def build_lead_key(lead_id: Column, email: Column, full_name: Column, domain: Column) -> Column:
    """Source lead_id, else sha2(lower(email)), else sha2(lower(full_name)|domain), else NULL."""
    by_name = F.when(full_name.isNotNull() & domain.isNotNull(),
                     F.sha2(F.concat_ws("|", F.lower(full_name), domain), 256))
    return F.coalesce(lead_id, F.sha2(F.lower(email), 256), by_name)


def _source_value(df: DataFrame, headers: list[str]) -> Column:
    present = [h for h in headers if h in df.columns]
    if not present:
        return F.lit(None).cast("string")
    if len(present) == 1:
        return F.col(f"`{present[0]}`")
    joined = F.concat_ws(" ", *[F.col(f"`{h}`") for h in present])
    return F.when(F.trim(joined) != "", joined)


def apply_column_map(df: DataFrame, column_map: dict[str, dict[str, Any]]) -> DataFrame:
    """Bronze -> ``_bronze`` (struct of the original row), one ``src_<field>`` column per logical
    field (NULL when unmapped or absent) and the load metadata."""
    rescued = F.col("_rescued_data") if "_rescued_data" in df.columns else F.lit(None).cast("string")
    return df.select(
        F.struct(*[F.col(f"`{c}`") for c in df.columns]).alias("_bronze"),
        *[_source_value(df, spec["headers"]).alias(f"src_{name}") for name, spec in column_map.items()],
        rescued.alias("_rescued"),
        "_source_file",
        "_ingested_at",
        "_row_hash",
    )


def unparseable(col: Column, ftype: str) -> Column:
    """True when a non-blank value does not parse as ``ftype`` (string never fails)."""
    pattern = {"integer": INTEGER_PATTERN, "integer_range": INTEGER_RANGE_PATTERN}.get(ftype)
    if pattern is None:
        return F.lit(False)
    value = F.trim(col)
    return F.coalesce((value != "") & ~value.rlike(pattern), F.lit(False))


def validate_leads(bronze: DataFrame, column_map: dict[str, dict[str, Any]], rules: dict[str, Any]) -> DataFrame:
    """Bronze rows -> standardised rows with features and ``reject_reason`` (NULL = goes to silver).

    Every bronze row comes out exactly once. Reasons are checked in order: missing_key,
    unparseable_value, rescued_data_present, then duplicate_key among the remaining rows
    (latest ``_ingested_at`` wins, ties broken by ``_row_hash``).
    """
    df = apply_column_map(bronze, column_map)
    df = (
        df.withColumn("source_lead_id", clean_text(F.col("src_lead_id")))
        .withColumn("full_name", clean_text(F.col("src_full_name"), "title"))
        .withColumn("email", clean_text(F.col("src_email"), "lower"))
        .withColumn("phone", clean_text(F.col("src_phone")))
        .withColumn("job_title", clean_text(F.col("src_job_title")))
        .withColumn("company_name", clean_text(F.col("src_company_name")))
        .withColumn("company_domain", normalise_domain(F.col("src_website")))
        .withColumn("industry", clean_text(F.col("src_industry"), "title"))
        .withColumn("company_size", clean_text(F.col("src_company_size")))
        .withColumn("revenue", clean_text(F.col("src_revenue")))
        .withColumn("country", clean_text(F.col("src_country"), "title"))
        .withColumn("notes", clean_notes(F.col("src_notes")))
    )
    df = (
        df.withColumn("lead_key", build_lead_key(F.col("source_lead_id"), F.col("email"), F.col("full_name"),
                                                 F.col("company_domain")))
        .withColumn("seniority_level", features.seniority_level(F.col("job_title"), rules))
        .withColumn("job_function", features.job_function(F.col("job_title"), rules))
        .withColumn("has_valid_website", features.has_valid_website(F.col("company_domain"), rules))
        .withColumn("company_size_band", features.company_size_band(F.col("company_size"), rules))
        .withColumn("notes_hash", notes.notes_hash(F.col("notes")))
    )

    bad_value = F.lit(False)
    for name, spec in column_map.items():
        bad_value = bad_value | unparseable(F.col(f"src_{name}"), spec["type"])
    pre_reason = (
        F.when(F.col("lead_key").isNull(), F.lit("missing_key"))
        .when(bad_value, F.lit("unparseable_value"))
        .when(F.col("_rescued").isNotNull(), F.lit("rescued_data_present"))
    )
    df = df.withColumn("_pre_reason", pre_reason).withColumn("_eligible", F.col("_pre_reason").isNull())
    rank = Window.partitionBy("lead_key", "_eligible").orderBy(F.col("_ingested_at").desc(), F.col("_row_hash"))
    df = df.withColumn(
        "reject_reason",
        F.coalesce(F.col("_pre_reason"), F.when(F.row_number().over(rank) > 1, F.lit("duplicate_key"))),
    )
    return df.drop("_pre_reason", "_eligible", "_rescued", *[f"src_{name}" for name in column_map])


def silver_rows(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("reject_reason").isNull()).select(*SILVER_COLUMN_NAMES)


def rejected_rows(validated: DataFrame) -> DataFrame:
    """Original bronze columns and values (incl. _source_file, _ingested_at) plus lead_key and reject_reason."""
    return validated.filter(F.col("reject_reason").isNotNull()).select("_bronze.*", "lead_key", "reject_reason")


def silver_schema_ddl() -> str:
    return ", ".join(f"{name} {dtype} COMMENT '{comment}'" for name, dtype, comment in SILVER_COLUMNS)
