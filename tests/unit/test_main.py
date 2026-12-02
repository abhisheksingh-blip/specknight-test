import json
import os
import tempfile
import unittest
from datetime import datetime, timezone

from amazon_sales.extract import main
from amazon_sales.extract.landing import LandingWriter
from amazon_sales.extract.run_log import InMemoryRunLog, make_row
from amazon_sales.extract.sp_api_client import CredentialError

from .helpers import ScriptedClient, load_bytes, load_json
from .test_orders import orders_client

UTC = timezone.utc
NOW = datetime(2025, 3, 20, 5, 0, tzinfo=UTC)
P = "/reports/2021-06-30"
BASE_ARGS = ["--catalog", "amazon_sales", "--job-run-id", "777", "--marketplace-ids", "ATVPDKIKX0DER",
             "--backfill-start-date", "2025-03-01"]


class ParseSettingsTests(unittest.TestCase):
    def test_defaults_and_splitting(self):
        s = main.parse_settings(BASE_ARGS + ["--seller-accounts", "eu1, us1", "--window-start", ""])
        self.assertEqual(s.seller_accounts, ["eu1", "us1"])
        self.assertEqual(s.marketplace_ids, ["ATVPDKIKX0DER"])
        self.assertEqual(s.landing_root, "/Volumes/amazon_sales/raw/landing")
        self.assertEqual(s.overlap_hours, 48)
        self.assertIsNone(s.window_start)
        self.assertEqual(s.backfill_start, datetime(2025, 3, 1, tzinfo=UTC))
        self.assertEqual(s.datasets, list(main.ALL_DATASETS))

    def test_rejects_unsafe_names_and_unknown_values(self):
        with self.assertRaises(SystemExit):
            main.parse_settings(["--catalog", "x; DROP", "--job-run-id", "1"])
        with self.assertRaises(KeyError):
            main.parse_settings(BASE_ARGS[:4] + ["--marketplace-ids", "BAD"])
        with self.assertRaises(SystemExit):
            main.parse_settings(BASE_ARGS + ["--datasets", "orders,ads"])


class RunTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.run_log = InMemoryRunLog()

    def tearDown(self):
        self.tmp.cleanup()

    def ctx(self, client, extra=(), job_run_id="777"):
        args = [a if a != "777" else job_run_id for a in BASE_ARGS]
        s = main.parse_settings(args + ["--landing-root", self.tmp.name, *extra])
        return main.Context(s, self.run_log, LandingWriter(self.tmp.name, job_run_id), lambda a, m: client, NOW)

    def test_orders_backfill_then_incremental_watermark(self):
        ctx = self.ctx(orders_client())
        main.run_orders(ctx)
        rows = [r for r in self.run_log.rows if r["dataset"] == "order_lines"]
        self.assertEqual([r["status"] for r in rows], ["SUCCEEDED"])
        self.assertEqual(rows[0]["record_count"], 3)
        self.assertEqual(rows[0]["extract_run_id"], "777-order_lines-default-ATVPDKIKX0DER-0")
        # not promoted yet: no watermark, so the next run would re-extract
        self.assertIsNone(self.run_log.watermark("order_lines", "default", "ATVPDKIKX0DER"))
        main.run_promote(ctx)
        self.assertEqual(self.run_log.watermark("order_lines", "default", "ATVPDKIKX0DER"), rows[0]["data_end_time"])
        normalized = rows[0]["normalized_file_path"]
        with open(normalized, encoding="utf-8") as fh:
            first = json.loads(fh.readline())
        self.assertEqual(first["_extract_run_id"], rows[0]["extract_run_id"])
        self.assertTrue(os.path.exists(first["_original_file"]))

        client = orders_client()
        main.run_orders(self.ctx(client, job_run_id="778"))
        self.assertIn("LastUpdatedAfter", client.calls[0][2])

    def test_failure_is_recorded_and_reraised(self):
        client = ScriptedClient({("GET", "/orders/v0/orders"): [CredentialError("token for account default rejected")]})
        with self.assertRaises(CredentialError):
            main.run_orders(self.ctx(client))
        self.assertEqual(self.run_log.rows[-1]["status"], "FAILED")
        self.assertIn("CredentialError", self.run_log.rows[-1]["error_message"])
        self.assertFalse(os.path.exists(os.path.join(self.tmp.name, "normalized")))

    def test_reports_and_settlement(self):
        doc = "https://example.invalid/"
        client = ScriptedClient(
            {
                ("POST", f"{P}/reports"): [{"reportId": "R1"}],
                ("GET", f"{P}/reports/R1"): [{"processingStatus": "CANCELLED"}],
                ("GET", f"{P}/reports"): [{"reports": [
                    {"reportId": "S1", "reportDocumentId": "SD1", "dataStartTime": "2025-03-01T00:00:00Z",
                     "dataEndTime": "2025-03-15T00:00:00Z", "marketplaceIds": ["ATVPDKIKX0DER"]}]}],
                ("GET", f"{P}/documents/SD1"): [{"url": doc + "s1"}],
            },
            downloads={doc + "s1": load_bytes("reports", "settlement.tsv")},
        )
        main.run_reports(self.ctx(client, ["--datasets", "returns_fba,settlement"]))
        by_ds = {r["dataset"]: r for r in self.run_log.rows}
        self.assertEqual(by_ds["returns_fba"]["status"], "NO_DATA")
        self.assertEqual(by_ds["settlement_list"]["record_count"], 1)
        self.assertEqual(by_ds["settlement"]["record_count"], 5)
        self.assertEqual(by_ds["settlement"]["report_id"], "S1")

    def test_catalog_no_candidates_is_no_data(self):
        client = ScriptedClient({("GET", "/catalog/2022-04-01/items/B0TEST0001"): [load_json("sp_api", "catalog_B0TEST0001.json")]})
        main.run_catalog(self.ctx(client), {})
        self.assertEqual(self.run_log.rows[-1]["status"], "NO_DATA")
        main.run_catalog(self.ctx(client, job_run_id="779"), {"ATVPDKIKX0DER": ["B0TEST0001"]})
        self.assertEqual(self.run_log.rows[-1]["record_count"], 1)
        self.assertIsNone(self.run_log.rows[-1]["unexpected_fields"])

    def test_schema_drift_logged_in_extract_runs(self):
        doc = "https://example.invalid/"
        listings = load_bytes("reports", "listings.tsv").replace(b"\tstatus\n", b"\tlisting-state\n", 1)
        client = ScriptedClient(
            {
                ("POST", f"{P}/reports"): [{"reportId": "L1"}],
                ("GET", f"{P}/reports/L1"): [{"processingStatus": "DONE", "reportDocumentId": "LD1"}],
                ("GET", f"{P}/documents/LD1"): [{"url": doc + "l1"}],
            },
            downloads={doc + "l1": listings},
        )
        main.run_reports(self.ctx(client, ["--datasets", "listings"]))
        row = self.run_log.rows[-1]
        self.assertEqual((row["dataset"], row["status"]), ("listings", "SUCCEEDED"))
        self.assertEqual(row["unexpected_fields"], "listing_state")

        catalog = load_json("sp_api", "catalog_B0TEST0001.json")
        catalog["summaries"][0]["brandName"] = catalog["summaries"][0].pop("brand")
        client = ScriptedClient({("GET", "/catalog/2022-04-01/items/B0TEST0001"): [catalog]})
        main.run_catalog(self.ctx(client, job_run_id="779"), {"ATVPDKIKX0DER": ["B0TEST0001"]})
        self.assertEqual(self.run_log.rows[-1]["unexpected_fields"], "item.summaries.brandName")

    def test_orders_without_drift_and_redacted_original(self):
        main.run_orders(self.ctx(orders_client()))
        row = self.run_log.rows[-1]
        self.assertIsNone(row["unexpected_fields"])
        main.run_promote(self.ctx(orders_client()))
        with open(row["original_file_path"], encoding="utf-8") as fh:
            original = fh.read()
        self.assertNotIn("Synthetic Buyer", original)
        self.assertNotIn("98101", original)

    def test_make_row_validates(self):
        with self.assertRaises(ValueError):
            make_row(extract_run_id="x", dataset="d", seller_account="a", status="DONE")
        with self.assertRaises(ValueError):
            make_row(extract_run_id="x", dataset="d", seller_account="a", status="SUCCEEDED", bogus=1)


if __name__ == "__main__":
    unittest.main()
