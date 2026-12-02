"""Job task build_gold: score every silver lead into gold_scored_leads (AC-7, AC-8, AC-11, AC-12).

Also applies the pii column tags on the pipeline tables (header names come from the column map,
which the SQL file tasks cannot read).
"""

import argparse
import logging
import os
import sys

GOLD_COLUMNS = (
    ("lead_key", "STRING NOT NULL", "Lead key from silver_leads"),
    ("company_name", "STRING", "Company name"),
    ("company_domain", "STRING", "Normalised company domain"),
    ("job_title", "STRING", "Job title"),
    ("seniority_level", "STRING NOT NULL", "Seniority derived from the job title"),
    ("job_function", "STRING NOT NULL", "Job function derived from the job title"),
    ("industry", "STRING", "Industry"),
    ("company_size_band", "STRING NOT NULL", "Employee-count band"),
    ("country", "STRING", "Country"),
    ("has_valid_website", "BOOLEAN NOT NULL", "Lead has a valid, non free-mail company domain"),
    ("notes_signal", "STRING NOT NULL", "Notes intent signal: High, Medium, Neutral, Low or Negative"),
    ("notes_reason", "STRING NOT NULL", "Reason for the notes signal"),
    ("title_points", "INT NOT NULL", "Job title contribution (0-40): seniority points + function fit points"),
    ("company_points", "INT NOT NULL", "Company contribution (0-25): sum of company attribute points, capped at 25"),
    ("website_points", "INT NOT NULL", "Website contribution (0-10): 10 for a valid company domain, else 0"),
    ("notes_points", "INT NOT NULL", "Notes contribution (0-25): points of the notes signal"),
    ("lead_score", "INT NOT NULL", "Lead score 0-100 = title_points + company_points + website_points + notes_points"),
    ("priority_tier", "STRING NOT NULL", "Hot (score >= 70), Warm (40-69) or Cold (< 40)"),
    ("score_drivers", "STRING NOT NULL", "Non-zero factor contributions, highest first"),
    ("scoring_version", "STRING NOT NULL", "Version of config/scoring_rules.yml used for this score"),
    ("scored_at", "TIMESTAMP NOT NULL", "When the lead was scored"),
)
GOLD_COMMENT = ("Gold: lead_score 0-100 = title_points + company_points + website_points + notes_points; "
                "tier Hot>=70, Warm 40-69, Cold<40. No contact fields.")


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--bundle-root", required=True)
    return p.parse_args(argv)


def gold_ddl(table: str) -> str:
    cols = ",\n  ".join(f"{n} {t} COMMENT '{c}'" for n, t, c in GOLD_COLUMNS)
    return f"CREATE TABLE IF NOT EXISTS {table} (\n  {cols}\n)\nCOMMENT '{GOLD_COMMENT}'"


def main(argv=None) -> None:
    args = parse_args(argv)
    sys.path.insert(0, os.path.join(args.bundle_root, "src"))
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from lead_scoring import config, governance, scoring

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("lead_scoring.build_gold")
    config.assert_target_catalog(args.catalog)
    config_dir = os.path.join(args.bundle_root, "config")
    rules = config.load_scoring_rules(os.path.join(config_dir, "scoring_rules.yml"))
    column_map = config.load_column_map(os.path.join(config_dir, "source_column_map.yml"))
    version = str(rules["scoring_version"])

    spark = SparkSession.builder.getOrCreate()
    prefix = f"`{args.catalog}`.`{args.schema}`"
    gold = f"{prefix}.gold_scored_leads"
    spark.sql(gold_ddl(gold))
    props = {r["key"] for r in spark.sql(f"SHOW TBLPROPERTIES {gold}").collect()}
    if "delta.constraints.lead_score_range" not in props:
        spark.sql(f"ALTER TABLE {gold} ADD CONSTRAINT lead_score_range CHECK (lead_score BETWEEN 0 AND 100)")

    silver = spark.read.table(f"{prefix}.silver_leads")
    signals = (
        spark.read.table(f"{prefix}.silver_lead_notes_signal")
        .filter(F.col("scoring_version") == version)
        .select("lead_key", "notes_hash", "notes_signal", "notes_reason")
    )
    joined = silver.join(signals, ["lead_key", "notes_hash"], "inner")
    silver_count, joined_count = silver.count(), joined.count()
    if joined_count != silver_count:
        raise RuntimeError(f"{silver_count - joined_count} silver leads have no notes signal for scoring_version "
                           f"{version}; run the notes_signal task first")

    scored = scoring.score_columns(joined, rules).select(
        *[F.col(n) for n, _, _ in GOLD_COLUMNS if n not in ("scoring_version", "scored_at")],
        F.lit(version).alias("scoring_version"),
        F.current_timestamp().alias("scored_at"),
    )
    scored.createOrReplaceTempView("scored_leads")
    spark.sql(f"INSERT OVERWRITE {gold} SELECT * FROM scored_leads")
    log.info("build_gold: scored %s leads with scoring_version %s", silver_count, version)

    bronze_columns = spark.read.table(f"{prefix}.bronze_leads_raw").columns
    for stmt in governance.pii_tag_statements(args.catalog, args.schema, column_map, bronze_columns):
        spark.sql(stmt)
    log.info("build_gold: applied pii tags to %s", ", ".join(config.pii_headers(column_map)))


if __name__ == "__main__":
    main()
