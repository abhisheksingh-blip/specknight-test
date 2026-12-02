"""Job task reconcile: AC-10 row counts across layers; writes gold_lead_scoring_run_audit and fails on mismatch."""

import argparse
import logging
import os
import sys

DDL = """CREATE TABLE IF NOT EXISTS {t} (
  run_id STRING NOT NULL COMMENT 'Job run ID of lead_scoring_refresh',
  scoring_version STRING NOT NULL COMMENT 'Scoring version of the run',
  bronze_rows BIGINT NOT NULL COMMENT 'Rows in bronze_leads_raw',
  silver_rows BIGINT NOT NULL COMMENT 'Rows in silver_leads',
  rejected_rows BIGINT NOT NULL COMMENT 'Rows in silver_leads_rejected',
  gold_rows BIGINT NOT NULL COMMENT 'Rows in gold_scored_leads',
  passed BOOLEAN NOT NULL COMMENT 'bronze_rows = silver_rows + rejected_rows and gold_rows = silver_rows',
  checked_at TIMESTAMP NOT NULL COMMENT 'When the check ran'
)
COMMENT 'Reconciliation: bronze_rows = silver_rows + rejected_rows and gold_rows = silver_rows.'"""


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--catalog", required=True)
    p.add_argument("--schema", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--bundle-root", required=True)
    return p.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)
    sys.path.insert(0, os.path.join(args.bundle_root, "src"))
    from pyspark.sql import SparkSession

    from lead_scoring import config, reconcile

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    log = logging.getLogger("lead_scoring.reconcile")
    config.assert_target_catalog(args.catalog)
    version = str(config.load_scoring_rules(os.path.join(args.bundle_root, "config", "scoring_rules.yml"))["scoring_version"])

    spark = SparkSession.builder.getOrCreate()
    prefix = f"`{args.catalog}`.`{args.schema}`"
    audit = f"{prefix}.gold_lead_scoring_run_audit"
    spark.sql(DDL.format(t=audit))

    def count(table: str) -> int:
        return spark.read.table(f"{prefix}.{table}").count()

    bronze, silver = count("bronze_leads_raw"), count("silver_leads")
    rejected, gold = count("silver_leads_rejected"), count("gold_scored_leads")
    passed = reconcile.check_counts(bronze, silver, rejected, gold)
    if bronze == 0:
        log.warning("No data has been loaded: upload the CSV to the landing volume and rerun")
    spark.sql(
        f"INSERT INTO {audit} VALUES (:run_id, :version, :bronze, :silver, :rejected, :gold, :passed, current_timestamp())",
        args={"run_id": args.run_id, "version": version, "bronze": bronze, "silver": silver,
              "rejected": rejected, "gold": gold, "passed": passed},
    )
    log.info("reconcile: bronze=%s silver=%s rejected=%s gold=%s passed=%s", bronze, silver, rejected, gold, passed)
    if not passed:
        raise RuntimeError(reconcile.mismatch_message(bronze, silver, rejected, gold))


if __name__ == "__main__":
    main()
