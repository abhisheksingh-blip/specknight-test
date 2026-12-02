import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

from amazon_sales.extract.run_log import EXTRACT_RUNS_COLUMNS
from amazon_sales.quality import governance, retention
from amazon_sales.quality.checks import DatasetCounts, collect_counts, evaluate, latest_attempts, run_checks

from .helpers import require_spark

NOW = datetime(2025, 3, 20, 6, 0, tzinfo=timezone.utc)


def counts(**overrides):
    base = dict(dataset="order_lines", target_table="c.curated.order_items", extracted=10, loaded=9, rejected=1,
                rescued=0, max_source_timestamp=NOW - timedelta(hours=1), max_updated_at=NOW)
    base.update(overrides)
    return DatasetCounts(**base)


class EvaluateTests(unittest.TestCase):
    def test_all_good(self):
        self.assertEqual(evaluate(counts(), NOW, 30), [])

    def test_schema_drift(self):
        [failure] = evaluate(counts(rescued=1), NOW, 30)
        self.assertIn("schema drift", failure)

    def test_stale(self):
        [failure] = evaluate(counts(max_source_timestamp=NOW - timedelta(hours=31)), NOW, 30)
        self.assertIn("stale", failure)
        [failure] = evaluate(counts(max_source_timestamp=None), NOW, 30)
        self.assertIn("stale", failure)

    def test_count_mismatch(self):
        [failure] = evaluate(counts(loaded=8), NOW, 30)
        self.assertIn("count mismatch", failure)

    def test_extractor_schema_drift(self):
        [failure] = evaluate(counts(unexpected_fields=("amount_value",)), NOW, 30)
        self.assertIn("schema drift", failure)
        self.assertIn("amount_value", failure)


class LatestAttemptsTests(unittest.TestCase):
    def test_retry_replaces_earlier_attempt(self):
        t = datetime(2025, 3, 20, 5, 0)
        rows = [
            {"extract_run_id": "e1", "status": "SUCCEEDED", "record_count": 5, "finished_at": t},
            {"extract_run_id": "e2", "status": "FAILED", "record_count": None, "finished_at": t},
            {"extract_run_id": "e1", "status": "SUCCEEDED", "record_count": 3, "finished_at": t + timedelta(minutes=10)},
            {"extract_run_id": "e2", "status": "SUCCEEDED", "record_count": 1, "finished_at": t + timedelta(minutes=10)},
        ]
        latest = {r["extract_run_id"]: r["record_count"] for r in latest_attempts(rows)}
        self.assertEqual(latest, {"e1": 3, "e2": 1})


class RetentionAndTagTests(unittest.TestCase):
    def test_purge_statements(self):
        stmts = retention.purge_statements("amazon_sales", "raw", 365)
        self.assertEqual(len(stmts), 2)
        self.assertIn("UPDATE amazon_sales.raw.bronze_order_lines SET ship_postal_code = NULL", stmts[0])
        self.assertIn("INTERVAL 365 DAYS", stmts[0])
        self.assertIn("bronze_returns_fba SET customer_comments = NULL", stmts[1])
        with self.assertRaises(ValueError):
            retention.purge_statements("c", "raw", 0)

    def test_purge_landing_files(self):
        with tempfile.TemporaryDirectory() as root:
            def write(dataset, name, rows, age_days):
                folder = os.path.join(root, "normalized", dataset, "run_id=1")
                os.makedirs(folder, exist_ok=True)
                path = os.path.join(folder, name)
                with open(path, "w", encoding="utf-8") as fh:
                    fh.writelines(json.dumps(r) + "\n" for r in rows)
                stamp = time.time() - age_days * 86400
                os.utime(path, (stamp, stamp))
                return path

            old = write("order_lines", "old.jsonl", [{"amazon_order_id": "A", "ship_postal_code": "98101"}], 400)
            new = write("order_lines", "new.jsonl", [{"amazon_order_id": "B", "ship_postal_code": "98102"}], 10)
            fba = write("returns_fba", "r.jsonl", [{"amazon_order_id": "C", "customer_comments": "synthetic"}], 400)
            other = write("settlement", "s.jsonl", [{"settlement_id": "9"}], 400)

            self.assertEqual(retention.purge_landing_files(root, 365), 2)
            with open(old, encoding="utf-8") as fh:
                self.assertEqual(json.loads(fh.read()), {"amazon_order_id": "A", "ship_postal_code": None})
            with open(fba, encoding="utf-8") as fh:
                self.assertIsNone(json.loads(fh.read())["customer_comments"])
            with open(new, encoding="utf-8") as fh:
                self.assertEqual(json.loads(fh.read())["ship_postal_code"], "98102")
            with open(other, encoding="utf-8") as fh:
                self.assertEqual(json.loads(fh.read()), {"settlement_id": "9"})
            self.assertEqual(os.listdir(os.path.join(root, "_staging", "_purge")), [])
            # 400 days later only new.jsonl still holds PII; already purged files are not rewritten again
            later = time.time() + 400 * 86400
            self.assertEqual(retention.purge_landing_files(root, 1, now=later), 1)
            with open(new, encoding="utf-8") as fh:
                self.assertIsNone(json.loads(fh.read())["ship_postal_code"])
            self.assertEqual(retention.purge_landing_files(root, 1, now=later), 0)
            with self.assertRaises(ValueError):
                retention.purge_landing_files(root, 0)

    def test_tag_statements(self):
        stmts = governance.tag_statements("amazon_sales", "raw", "curated", "reporting")
        self.assertIn("SET TAG ON TABLE amazon_sales.reporting.daily_sales `source` = `amazon_sp_api`", stmts)
        self.assertIn("SET TAG ON COLUMN amazon_sales.curated.order_items.ship_postal_code `pii` = `quasi_identifier`",
                      stmts)
        self.assertIn("SET TAG ON COLUMN amazon_sales.raw.bronze_returns_fba.customer_comments `pii` = `free_text`",
                      stmts)


# Naive timestamps round-trip unchanged through local Spark; collect_counts reads them as UTC.
T0 = datetime(2025, 3, 20, 5, 0)
UTC = timezone.utc
RUNS_SCHEMA = ", ".join(f"{n} {t}" for n, t in EXTRACT_RUNS_COLUMNS)


def run_row(erid, job, dataset, status, record_count, finished_at, unexpected=None):
    row = dict.fromkeys(n for n, _ in EXTRACT_RUNS_COLUMNS)
    row.update(extract_run_id=erid, job_run_id=job, dataset=dataset, seller_account="default", status=status,
               record_count=record_count, finished_at=finished_at, unexpected_fields=unexpected)
    return tuple(row[n] for n, _ in EXTRACT_RUNS_COLUMNS)


class CollectCountsSparkTests(unittest.TestCase):
    """collect_counts / run_checks against small local tables (catalog spark_catalog)."""

    @classmethod
    def setUpClass(cls):
        cls.spark = spark = require_spark(cls)
        cls.tmp = tempfile.TemporaryDirectory()
        for db in ("qc_raw", "qc_cur"):
            spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
            spark.sql(f"CREATE DATABASE {db} LOCATION '{os.path.join(cls.tmp.name, db)}'")

        def table(name, schema, rows):
            spark.createDataFrame(rows, schema).write.mode("overwrite").saveAsTable(f"spark_catalog.{name}")

        later = T0 + timedelta(minutes=10)
        table("qc_raw.extract_runs", RUNS_SCHEMA, [
            # J1: e1 retried (the second attempt overwrote the file), e2 failed for good,
            # e3 re-extracted an order item that e1 also has (overlapping windows).
            run_row("e1", "J1", "order_lines", "SUCCEEDED", 5, T0),
            run_row("e1", "J1", "order_lines", "SUCCEEDED", 3, later),
            run_row("e2", "J1", "order_lines", "FAILED", None, later),
            run_row("e3", "J1", "order_lines", "SUCCEEDED", 1, later),
            run_row("sl", "J1", "settlement_list", "SUCCEEDED", 1, T0 - timedelta(hours=2)),
            run_row("s1", "J1", "settlement", "SUCCEEDED", 1, later),
            run_row("c1", "J1", "catalog_items", "SUCCEEDED", 2, later, "item.summaries.brandName"),
            run_row("J1-promote", "J1", "_promote", "SUCCEEDED", 3, later),
            # J2 extracted later but was never promoted: it must not count as fresh data.
            run_row("x1", "J2", "order_lines", "SUCCEEDED", 1, T0 + timedelta(hours=3)),
            run_row("x2", "J2", "settlement_list", "SUCCEEDED", 0, T0 + timedelta(hours=3)),
        ])
        bronze = "amazon_order_id string, order_item_id string, _extract_run_id string, _rescued_data string"
        table("qc_raw.bronze_order_lines", bronze, [
            ("O1", "1", "e1", None), ("O1", "2", "e1", None), (None, "3", "e1", None), ("O1", "2", "e3", None),
            ("O9", "9", "old", None),
        ])
        table("qc_cur.order_items", "amazon_order_id string, order_item_id string, _extract_run_id string, "
              "_updated_at timestamp", [
                  ("O1", "1", "e1", later), ("O1", "2", "e3", later), ("O9", "9", "old", T0 - timedelta(days=1))])
        table("qc_raw.bronze_settlement", "settlement_id string, _line_number bigint, _extract_run_id string, "
              "_rescued_data string", [("9", 2, "s1", None)])
        table("qc_cur.settlement_transactions", "settlement_id string, line_number bigint, _extract_run_id string, "
              "_updated_at timestamp", [("9", 2, "s1", later)])
        table("qc_raw.bronze_catalog_items", "asin string, marketplace_id string, _extract_run_id string, "
              "_rescued_data string, _ingested_at timestamp", [
                  ("B1", "M", "c1", None, later), ("B2", "M", "c1", '{"new": "x"}', later)])
        table("qc_raw.quarantine", "source_dataset string, reject_reason string, _extract_run_id string", [
            ("order_lines", "missing_order_id", "e1"), ("settlement", "missing_order_id", "e1")])

    @classmethod
    def tearDownClass(cls):
        for db in ("qc_raw", "qc_cur"):
            cls.spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
        cls.tmp.cleanup()

    def counts(self, dataset, job="J1"):
        return collect_counts(self.spark, "spark_catalog", "qc_raw", "qc_cur", job, dataset)

    def test_retry_failed_extract_and_scd1_collapse(self):
        c = self.counts("order_lines")
        self.assertEqual(c.target_table, "spark_catalog.qc_cur.order_items")
        # latest attempt of e1 (3) + e3 (1); the FAILED e2 is not counted
        self.assertEqual(c.extracted, 4)
        self.assertEqual(c.rejected, 1)
        # 2 curated rows, but 3 bronze rows of this run map to them (O1|2 twice)
        self.assertEqual(c.loaded, 3)
        self.assertEqual(c.rescued, 0)
        self.assertEqual(c.unexpected_fields, ())
        self.assertEqual(evaluate(c, T0.replace(tzinfo=UTC) + timedelta(hours=1), 30), [])

    def test_unpromoted_runs_do_not_count_as_fresh(self):
        c = self.counts("order_lines")
        self.assertEqual(c.max_source_timestamp, (T0 + timedelta(minutes=10)).replace(tzinfo=UTC))
        unpromoted = self.counts("order_lines", job="J2")
        self.assertEqual(unpromoted.max_source_timestamp, c.max_source_timestamp)

    def test_settlement_freshness_uses_settlement_list(self):
        c = self.counts("settlement")
        self.assertEqual(c.max_source_timestamp, (T0 - timedelta(hours=2)).replace(tzinfo=UTC))
        self.assertEqual((c.extracted, c.loaded, c.rejected), (1, 1, 0))

    def test_raw_target_subtracts_nothing_rejected_and_reports_drift(self):
        c = self.counts("catalog_items")
        self.assertEqual(c.target_table, "spark_catalog.qc_raw.bronze_catalog_items")
        self.assertEqual((c.extracted, c.loaded, c.rejected, c.rescued), (2, 2, 0, 1))
        self.assertEqual(c.unexpected_fields, ("item.summaries.brandName",))

    def test_run_checks_writes_one_audit_row_per_dataset(self):
        now = T0.replace(tzinfo=UTC) + timedelta(hours=1)
        failures = run_checks(self.spark, "spark_catalog", "qc_raw", "qc_cur", "J1",
                              ["order_lines", "settlement", "catalog_items"], 30, now)
        self.assertEqual(len(failures), 2)
        self.assertTrue(all("schema drift" in f for f in failures))
        audit = {r["dataset"]: r for r in self.spark.table("spark_catalog.qc_raw.load_audit")
                 .filter("job_run_id = 'J1'").collect()}
        self.assertEqual(set(audit), {"order_lines", "settlement", "catalog_items"})
        self.assertEqual(audit["order_lines"]["check_status"], "PASSED")
        self.assertEqual((audit["order_lines"]["extracted_records"], audit["order_lines"]["loaded_records"],
                          audit["order_lines"]["rejected_records"]), (4, 3, 1))
        self.assertEqual(audit["catalog_items"]["check_status"], "FAILED")
        self.assertIn("brandName", audit["catalog_items"]["check_message"])


if __name__ == "__main__":
    unittest.main()
