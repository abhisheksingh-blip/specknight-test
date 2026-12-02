"""End-to-end checks of AC-1 and AC-3 to AC-10 on the ``dev`` target, using synthetic landing files.

Each batch is written exactly as ``extract_*`` + ``promote_landing`` would write it (same
allowlist and lineage code), logged in extract_runs, then the pipeline is run.
Run: AMAZON_SALES_INTEGRATION=1 python -m unittest tests.integration.test_pipeline_e2e
(after ``databricks bundle deploy -t dev`` and one ``--only setup_governance*`` run).
"""

from __future__ import annotations

import json
import os
import sys
import unittest
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src"))

from amazon_sales import schemas  # noqa: E402
from amazon_sales.extract.landing import allowlist_fields  # noqa: E402

from .harness import ENABLED, SKIP_REASON, Workspace, bundle_names, run  # noqa: E402

MID = "ATVPDKIKX0DER"


def order_line(order_id, item_id, status, updated, **kw):
    row = {"amazon_order_id": order_id, "order_item_id": item_id, "purchase_date": "2025-03-01T06:30:00Z",
           "last_update_date": updated, "order_status": status, "marketplace_id": MID, "seller_sku": "SKU-RED",
           "asin": "B0TEST0001", "quantity_ordered": "1", "item_price": "25.00", "currency_code": "USD",
           "ship_postal_code": "98101"}
    row.update(kw)
    return row


BATCHES = {
    "batch1": {"order_lines": [order_line("111-1", "1", "Pending", "2025-03-01T07:00:00Z"),
                               order_line("111-2", "2", "Shipped", "2025-03-01T08:00:00Z")]},
    "overlap": {"order_lines": [order_line("111-2", "2", "Shipped", "2025-03-01T08:00:00Z")]},
    "batch2_status_change": {"order_lines": [order_line("111-1", "1", "Canceled", "2025-03-02T07:00:00Z")]},
    "bad_rows": {"order_lines": [order_line(None, "3", "Pending", "2025-03-02T07:00:00Z"),
                                 order_line("111-4", "4", "Pending", "2025-03-02T07:00:00Z", item_price="12,34")]},
    "refund": {"settlement": [
        {"settlement_id": "9001", "_line_number": 2, "transaction_type": "Refund", "amazon_order_id": "111-2",
         "order_item_code": "2", "adjustment_id": "ADJ1", "amount_type": "ItemPrice", "amount_description": "Principal",
         "amount": "-10.00", "currency": "USD", "posted_date_time": "2025-03-05 12:00:00 UTC",
         "marketplace_name": "Amazon.com", "sku": "SKU-RED"}]},
}


@unittest.skipUnless(ENABLED, SKIP_REASON)
class PipelineE2ETest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ws = Workspace()
        cls.n = bundle_names("dev")
        c, raw = cls.n["catalog"], cls.n["raw"]
        cls.raw = f"{c}.{raw}"
        cls.cur = f"{c}.{cls.n['curated']}"
        cls.rep = f"{c}.{cls.n['reporting']}"
        cls.landing = f"/Volumes/{c}/{raw}/landing"
        cls.prefix = f"it{uuid.uuid4().hex[:8]}"

    # -- helpers --------------------------------------------------------------------

    def load(self, batch: str, extra_field: str | None = None) -> str:
        job_run_id = f"{self.prefix}-{batch}"
        for dataset, rows in BATCHES[batch].items():
            erid = f"{job_run_id}-{dataset}"
            lines = []
            for i, row in enumerate(rows, start=1):
                out = allowlist_fields(dataset, row)
                if extra_field:
                    out[extra_field] = "new"
                out.update({"_line_number": row.get("_line_number", i), "_extract_run_id": erid,
                            "_seller_account": "default", "_marketplace_id": MID,
                            "_original_file": f"{self.landing}/original/{dataset}/run_id={job_run_id}/{erid}.json"})
                lines.append(json.dumps(out))
            self.ws.upload(f"{self.landing}/original/{dataset}/run_id={job_run_id}/{erid}.json", b"{}")
            self.ws.upload(f"{self.landing}/normalized/{dataset}/run_id={job_run_id}/{erid}.jsonl",
                           ("\n".join(lines) + "\n").encode())
            self.ws.sql(
                f"INSERT INTO {self.raw}.extract_runs (extract_run_id, job_run_id, dataset, seller_account, "
                "marketplace_id, status, record_count, finished_at) VALUES "
                "(:erid, :job, :ds, 'default', :mid, 'SUCCEEDED', :n, current_timestamp())",
                {"erid": erid, "job": job_run_id, "ds": dataset, "mid": MID, "n": str(len(rows))},
            )
        run(["databricks", "bundle", "run", "-t", "dev", "amazon_sales_pipeline"])
        return job_run_id

    def count(self, sql: str) -> int:
        return int(self.ws.scalar(sql))

    # -- tests (run in name order) --------------------------------------------------------

    def test_1_documentation_and_location(self):  # AC-1
        self.load("batch1")
        for schema, names in ((self.n["curated"], schemas.CURATED_TABLES), (self.n["reporting"], schemas.REPORTING_TABLES)):
            for table in names:
                row = self.ws.sql(
                    f"SELECT table_owner, comment FROM {self.n['catalog']}.information_schema.tables "
                    "WHERE table_schema = :s AND table_name = :t", {"s": schema, "t": table})
                self.assertTrue(row and row[0][0] and row[0][1], f"{schema}.{table} owner/comment")
                missing = self.count(
                    f"SELECT count(*) FROM {self.n['catalog']}.information_schema.columns "
                    "WHERE table_schema = :s AND table_name = :t AND (comment IS NULL OR comment = '')",
                    {"s": schema, "t": table})
                self.assertEqual(missing, 0, f"{schema}.{table} has undocumented columns")
        self.assertNotEqual(self.n["catalog"], "samples")

    def test_2_no_duplicates_on_rerun(self):  # AC-3
        self.load("batch1")
        self.load("overlap")
        dupes = self.count(f"SELECT count(*) - count(DISTINCT amazon_order_id, order_item_id) FROM {self.cur}.order_items")
        self.assertEqual(dupes, 0)

    def test_3_status_change(self):  # AC-4
        before = self.ws.scalar(f"SELECT _updated_at FROM {self.cur}.order_items WHERE amazon_order_id = '111-1'")
        self.load("batch2_status_change")
        status, after = self.ws.sql(
            f"SELECT order_status, _updated_at FROM {self.cur}.order_items WHERE amazon_order_id = '111-1'")[0]
        self.assertEqual(status, "Canceled")
        self.assertGreater(after, before)

    def test_4_refund_links_to_order_item(self):  # AC-5
        self.load("refund")
        linked = self.count(
            f"SELECT count(*) FROM {self.cur}.refunds r JOIN {self.cur}.order_items i "
            "USING (amazon_order_id, order_item_id) WHERE r.refund_principal = -10.00")
        self.assertEqual(linked, 1)

    def test_5_quarantine(self):  # AC-8
        self.load("bad_rows")
        reasons = {r[0] for r in self.ws.sql(
            f"SELECT reject_reason FROM {self.raw}.quarantine WHERE _extract_run_id LIKE :p", {"p": f"{self.prefix}-bad_rows%"})}
        self.assertEqual(reasons, {"missing_order_id", "unparseable_amount"})
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.cur}.order_items WHERE amazon_order_id = '111-4'"), 0)
        payloads = self.ws.sql(f"SELECT payload FROM {self.raw}.quarantine WHERE _extract_run_id LIKE :p",
                               {"p": f"{self.prefix}-bad_rows%"})
        self.assertTrue(all("ship_postal_code" not in p[0] for p in payloads))

    def test_6_schema_drift_is_rescued(self):  # AC-7 (quality_checks fails the job on rescued rows)
        job = self.load("batch1", extra_field="new_amazon_column")
        rescued = self.count(f"SELECT count(*) FROM {self.raw}.bronze_order_lines "
                             f"WHERE _rescued_data IS NOT NULL AND _extract_run_id LIKE '{job}%'")
        self.assertGreater(rescued, 0)

    def test_7_staged_files_are_not_loaded(self):  # AC-7
        version = self.ws.sql(f"DESCRIBE HISTORY {self.cur}.order_items LIMIT 1")[0][0]
        rows = self.count(f"SELECT count(*) FROM {self.cur}.order_items")
        self.ws.upload(f"{self.landing}/_staging/{self.prefix}-failed/normalized/order_lines/x.jsonl",
                       json.dumps({"amazon_order_id": "999-9", "order_item_id": "9"}).encode())
        run(["databricks", "bundle", "run", "-t", "dev", "amazon_sales_pipeline"])
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.cur}.order_items"), rows)
        self.assertEqual(self.ws.sql(f"DESCRIBE HISTORY {self.cur}.order_items LIMIT 1")[0][0], version)

    def test_8_pii(self):  # AC-9
        for table in (f"{self.cur}.orders", f"{self.rep}.daily_sales"):
            cols = {r[0] for r in self.ws.sql(f"SHOW COLUMNS IN {table}")}
            self.assertFalse({c for c in cols if c.startswith(("buyer", "email", "phone", "address"))
                              or (c.startswith("ship_") and c != "ship_country")})
        profile = os.environ.get("DATABRICKS_NON_PII_PROFILE")
        if profile:
            reader = Workspace(profile)
            self.assertEqual(int(reader.scalar(
                f"SELECT count(*) FROM {self.cur}.order_items WHERE ship_postal_code IS NOT NULL")), 0)

    def test_9_lineage_and_freshness(self):  # AC-6, AC-10
        orphans = self.count(
            f"SELECT count(*) FROM {self.cur}.order_items i LEFT ANTI JOIN {self.raw}.extract_runs e "
            "ON i._extract_run_id = e.extract_run_id")
        self.assertEqual(orphans, 0)
        self.assertEqual(self.count(f"SELECT count(*) FROM {self.cur}.order_items "
                                    "WHERE _updated_at IS NULL OR _ingested_at IS NULL"), 0)
        for (path,) in self.ws.sql(f"SELECT DISTINCT _source_file FROM {self.cur}.order_items LIMIT 5"):
            self.assertTrue(self.ws.exists(path.replace("dbfs:", "")), path)


if __name__ == "__main__":
    unittest.main()
