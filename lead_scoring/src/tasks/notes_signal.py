"""Job task notes_signal: store one notes signal per (lead_key, notes_hash, scoring_version) (AC-6, AC-8).

Only leads without a stored signal are processed, and the MERGE only inserts, so a rerun never
recomputes (or re-bills ai_query for) an existing signal.
"""

import argparse
import logging
import os
import sys


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--notes-method", choices=["keyword", "ai_query"], default="keyword")
    p.add_argument("--ai-endpoint", default="databricks-claude-sonnet-4")
    p.add_argument("--bundle-root", required=True)
    return p.parse_args(argv)


DDL = """CREATE TABLE IF NOT EXISTS {t} (
  lead_key STRING NOT NULL COMMENT 'Lead key from silver_leads',
  notes_hash STRING NOT NULL COMMENT 'sha2-256 of the notes the signal was computed from',
  scoring_version STRING NOT NULL COMMENT 'Version of config/scoring_rules.yml the signal belongs to',
  notes_method STRING NOT NULL COMMENT 'keyword, ai_query or keyword_fallback (AI answer missing or invalid)',
  notes_signal STRING NOT NULL COMMENT 'High, Medium, Neutral, Low or Negative',
  notes_reason STRING NOT NULL COMMENT 'Short reason for the signal',
  model_name STRING COMMENT 'Serving endpoint used when notes_method = ai_query',
  generated_at TIMESTAMP NOT NULL COMMENT 'When the signal was generated'
)
COMMENT 'Notes intent signal and reason; generated once per (lead_key, notes_hash, scoring_version) by keyword rules or ai_query.'"""


def main(argv=None) -> None:
    args = parse_args(argv)
    sys.path.insert(0, os.path.join(args.bundle_root, "src"))
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    from lead_scoring import config, notes

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("lead_scoring.notes_signal")
    config.assert_target_catalog(args.catalog)
    rules = config.load_scoring_rules(os.path.join(args.bundle_root, "config", "scoring_rules.yml"))
    version = str(rules["scoring_version"])

    spark = SparkSession.builder.getOrCreate()
    prefix = f"`{args.catalog}`.`{args.schema}`"
    target = f"{prefix}.silver_lead_notes_signal"
    spark.sql(DDL.format(t=target))

    silver = spark.read.table(f"{prefix}.silver_leads").select("lead_key", "notes", "notes_hash")
    stored = spark.read.table(target).filter(F.col("scoring_version") == version).select("lead_key", "notes_hash")
    todo = silver.join(stored, ["lead_key", "notes_hash"], "left_anti")

    keyword = notes.keyword_notes_signal(F.col("notes"), rules)
    if args.notes_method == "ai_query":
        blank = notes.is_blank(F.col("notes"))
        with_kw = todo.withColumn("_kw", keyword)
        no_ai = with_kw.filter(blank).withColumn(
            "_sig", F.struct(F.col("_kw.signal").alias("signal"), F.col("_kw.reason").alias("reason"),
                             F.lit("keyword").alias("method")))
        ai = (
            with_kw.filter(~blank)
            .withColumn("_prompt", notes.build_ai_prompt(F.col("notes")))
            .withColumn("_ai", F.expr(notes.ai_query_expr(args.ai_endpoint, "_prompt")))
            .withColumn("_sig", notes.normalise_ai_signal(notes.ai_response_text(F.col("_ai")), F.col("_kw")))
        )
        cols = ["lead_key", "notes_hash", "_sig"]
        signals = no_ai.select(*cols).unionByName(ai.select(*cols))
        model = F.when(F.col("_sig.method") == "ai_query", F.lit(args.ai_endpoint))
    else:
        signals = todo.withColumn(
            "_sig", F.struct(keyword["signal"].alias("signal"), keyword["reason"].alias("reason"),
                             F.lit("keyword").alias("method")))
        model = F.lit(None).cast("string")

    new_rows = signals.select(
        "lead_key",
        "notes_hash",
        F.lit(version).alias("scoring_version"),
        F.col("_sig.method").alias("notes_method"),
        F.col("_sig.signal").alias("notes_signal"),
        F.col("_sig.reason").alias("notes_reason"),
        model.alias("model_name"),
        F.current_timestamp().alias("generated_at"),
    )
    # Delta materializes a non-deterministic MERGE source (ai_query) once, so each new lead is
    # sent to the endpoint once per run.
    new_rows.createOrReplaceTempView("new_notes_signals")
    result = spark.sql(f"""
        MERGE INTO {target} t
        USING new_notes_signals s
        ON t.lead_key = s.lead_key AND t.notes_hash = s.notes_hash AND t.scoring_version = s.scoring_version
        WHEN NOT MATCHED THEN INSERT *
    """).collect()
    inserted = result[0]["num_inserted_rows"] if result else 0
    total = silver.count()
    log.info("notes_signal: method=%s version=%s inserted=%s reused=%s", args.notes_method, version, inserted,
             total - inserted)


if __name__ == "__main__":
    main()
