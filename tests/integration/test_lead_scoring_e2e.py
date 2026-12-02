"""End-to-end checks of TES-1 (AC-1 to AC-12) on the lead_scoring ``dev`` target with the fixture CSV.

Expected counts for tests/fixtures/leads_sample.csv (25 data rows, synthetic people only):
  bronze 25; rejected: missing_key 1 (blank id/email/name), unparseable_value 1 (company size
  "lots"), duplicate_key 1 (L002 twice); L020 has an extra field, so Auto Loader may also reject
  it as rescued_data_present (silver 22 or 21). bronze = silver + rejected either way.

Run (after `cd lead_scoring && databricks bundle deploy -t dev --var catalog=<catalog>`):
  LEAD_SCORING_INTEGRATION=1 LEAD_SCORING_CATALOG=<catalog> LEAD_SCORING_SCHEMA=<dev_prefixed_schema> \
  DATABRICKS_CONFIG_PROFILE=<profile> DATABRICKS_WAREHOUSE_ID=6ccd38a80fc899e0 \
  DATABRICKS_NON_PII_PROFILE=<profile outside lead_scoring_pii_readers> \
  python -m unittest tests.integration.test_lead_scoring_e2e
"""

from __future__ import annotations

import os
import re
import subprocess
import unittest

from .harness import REPO, Workspace

ENABLED = os.environ.get("LEAD_SCORING_INTEGRATION") == "1"
SKIP_REASON = ("set LEAD_SCORING_INTEGRATION=1, LEAD_SCORING_CATALOG, LEAD_SCORING_SCHEMA, "
               "DATABRICKS_CONFIG_PROFILE and DATABRICKS_WAREHOUSE_ID")
BUNDLE = os.path.join(REPO, "lead_scoring")
FIXTURE = os.path.join(REPO, "tests", "fixtures", "leads_sample.csv")
FIXTURE_ROWS = 25
VIEWS = ("gold_leads_by_tier_v", "gold_score_distribution_v", "gold_score_by_seniority_v", "gold_score_by_function_v",
         "gold_score_by_company_attribute_v", "gold_website_share_v", "gold_top_leads_v")
SCORE_COLUMNS = ("title_points", "company_points", "website_points", "notes_points", "lead_score", "priority_tier",
                 "score_drivers", "scoring_version", "scored_at")


def run_job() -> None:
    cmd = ["databricks", "bundle", "run", "lead_scoring_refresh", "-t", "dev",
           "--var", f"catalog={os.environ['LEAD_SCORING_CATALOG']}"]
    result = subprocess.run(cmd, cwd=BUNDLE, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise AssertionError(f"{' '.join(cmd)} failed:\n{result.stderr[-4000:]}")


@unittest.skipUnless(ENABLED, SKIP_REASON)
class LeadScoringE2ETest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ws = Workspace()
        cls.catalog, cls.schema = os.environ["LEAD_SCORING_CATALOG"], os.environ["LEAD_SCORING_SCHEMA"]
        cls.s = f"`{cls.catalog}`.`{cls.schema}`"
        with open(FIXTURE, "rb") as fh:
            cls.ws.upload(f"/Volumes/{cls.catalog}/{cls.schema}/landing/ai_lead_scoring/leads_sample.csv", fh.read())
        run_job()

    def count(self, sql: str) -> int:
        return int(self.ws.scalar(sql))

    def test_01_bronze_row_count(self):  # AC-1
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.s}.bronze_leads_raw"), FIXTURE_ROWS)
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.s}.bronze_leads_raw "
                                    "WHERE _source_file IS NULL OR _ingested_at IS NULL"), 0)
        self.assertEqual(self.ws.scalar(f"SELECT company_size FROM {self.s}.bronze_leads_raw WHERE first_name = 'Dan'"), "lots")

    def test_02_silver_unique_and_rejects(self):  # AC-3
        self.assertEqual(self.count(f"SELECT count(*) - count(DISTINCT lead_key) FROM {self.s}.silver_leads"), 0)
        reasons = dict(self.ws.sql(f"SELECT reject_reason, count(*) FROM {self.s}.silver_leads_rejected GROUP BY 1"))
        for reason in ("missing_key", "unparseable_value", "duplicate_key"):
            self.assertEqual(int(reasons.get(reason, 0)), 1, reason)
        self.assertEqual(self.ws.scalar(f"SELECT company_domain FROM {self.s}.silver_leads WHERE source_lead_id = 'L016'"),
                         "quinn-tech.co.uk")

    def test_03_features_not_null(self):  # AC-4, AC-5, AC-6
        self.assertEqual(self.count(
            f"SELECT count(*) FROM {self.s}.gold_scored_leads WHERE seniority_level IS NULL OR job_function IS NULL "
            "OR has_valid_website IS NULL OR notes_signal IS NULL OR notes_reason IS NULL"), 0)
        self.assertEqual(self.ws.scalar(
            f"SELECT notes_reason FROM {self.s}.gold_scored_leads g JOIN {self.s}.silver_leads s USING (lead_key) "
            "WHERE s.source_lead_id = 'L007'"), "No notes provided")

    def test_04_gold_scores(self):  # AC-7
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.s}.gold_scored_leads"),
                         self.count(f"SELECT count(*) FROM {self.s}.silver_leads"))
        self.assertEqual(self.count(
            f"SELECT count(*) FROM {self.s}.gold_scored_leads WHERE lead_score <> title_points + company_points "
            "+ website_points + notes_points OR lead_score NOT BETWEEN 0 AND 100 "
            "OR priority_tier NOT IN ('Hot', 'Warm', 'Cold') OR scoring_version IS NULL OR scored_at IS NULL"), 0)

    def test_05_views_return_rows(self):  # AC-9
        import json

        with open(os.path.join(BUNDLE, "dashboards", "lead_scoring.lvdash.json"), encoding="utf-8") as fh:
            datasets = json.load(fh)["datasets"]
        for view in VIEWS:
            self.assertGreater(self.count(f"SELECT count(*) FROM {self.s}.{view}"), 0, view)
        for ds in datasets:  # the dashboard queries run as written
            query = re.sub(r"FROM (\w+)", rf"FROM {self.s}.\1", "".join(ds["queryLines"]))
            self.ws.sql(query)

    def test_06_reconciliation_audit(self):  # AC-10
        row = self.ws.sql(f"SELECT passed, bronze_rows, silver_rows + rejected_rows FROM "
                          f"{self.s}.gold_lead_scoring_run_audit ORDER BY checked_at DESC LIMIT 1")[0]
        self.assertEqual(row[0], "true")
        self.assertEqual(row[1], row[2])

    def test_07_catalog_metadata(self):  # AC-11
        self.assertNotEqual(self.catalog.lower(), "samples")
        missing = self.ws.sql(
            f"SELECT table_name FROM `{self.catalog}`.information_schema.tables WHERE table_schema = :s "
            "AND (comment IS NULL OR comment = '')", {"s": self.schema})
        self.assertEqual(missing, [])
        cols = ", ".join(f"'{c}'" for c in SCORE_COLUMNS)
        undocumented = self.ws.sql(
            f"SELECT column_name FROM `{self.catalog}`.information_schema.columns WHERE table_schema = :s "
            f"AND table_name = 'gold_scored_leads' AND column_name IN ({cols}) AND (comment IS NULL OR comment = '')",
            {"s": self.schema})
        self.assertEqual(undocumented, [])
        self.assertEqual(self.count("SELECT count(*) FROM samples.information_schema.schemata "
                                    "WHERE schema_name LIKE '%lead_scoring%'"), 0)

    def test_08_pii(self):  # AC-12
        gold_cols = {r[0] for r in self.ws.sql(
            f"SELECT column_name FROM `{self.catalog}`.information_schema.columns WHERE table_schema = :s "
            "AND table_name = 'gold_scored_leads'", {"s": self.schema})}
        self.assertFalse(gold_cols & {"full_name", "email", "phone", "first_name", "last_name"})
        tagged = self.count(f"SELECT count(*) FROM `{self.catalog}`.information_schema.column_tags WHERE schema_name = :s "
                            "AND table_name = 'silver_leads' AND tag_name = 'pii'", {"s": self.schema})
        self.assertEqual(tagged, 3)
        profile = os.environ.get("DATABRICKS_NON_PII_PROFILE")
        if not profile:
            self.skipTest("set DATABRICKS_NON_PII_PROFILE to check masking as a non-PII reader")
        values = Workspace(profile).sql(f"SELECT DISTINCT email FROM {self.s}.gold_top_leads_v WHERE email IS NOT NULL")
        self.assertEqual(values, [["***"]])

    def test_09_rerun_idempotent_and_same_scores(self):  # AC-2, AC-8
        before = self.ws.sql(f"SELECT lead_key, lead_score, priority_tier FROM {self.s}.gold_scored_leads ORDER BY 1")
        signals = self.count(f"SELECT count(*) FROM {self.s}.silver_lead_notes_signal")
        run_job()
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.s}.bronze_leads_raw"), FIXTURE_ROWS)
        self.assertEqual(self.ws.sql(f"SELECT lead_key, lead_score, priority_tier FROM {self.s}.gold_scored_leads ORDER BY 1"),
                         before)
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.s}.silver_lead_notes_signal"), signals)


if __name__ == "__main__":
    unittest.main()
