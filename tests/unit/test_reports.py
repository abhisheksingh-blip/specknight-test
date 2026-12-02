import gzip
import unittest
from datetime import datetime, timezone

from amazon_sales.extract import catalog
from amazon_sales.extract.reports import (
    FBA_RETURNS,
    apply_settlement_header,
    list_settlement_reports,
    parse_flat_file,
    request_and_download,
)
from amazon_sales.extract.sp_api_client import ReportFailedError, SpApiError

from .helpers import ScriptedClient, load_bytes, load_json

UTC = timezone.utc
P = "/reports/2021-06-30"


def report_client(status, compression=None, data=b"a\tb\n1\t2\n"):
    doc = {"reportDocumentId": "DOC1", "url": "https://example.invalid/doc"}
    if compression:
        doc["compressionAlgorithm"] = compression
        data = gzip.compress(data)
    return ScriptedClient(
        {
            ("POST", f"{P}/reports"): [{"reportId": "R1"}],
            ("GET", f"{P}/reports/R1"): [{"processingStatus": "IN_PROGRESS"},
                                         {"processingStatus": status, "reportDocumentId": "DOC1"}],
            ("GET", f"{P}/documents/DOC1"): [doc],
        },
        downloads={"https://example.invalid/doc": data},
    )


class FlatFileTests(unittest.TestCase):
    def test_parse_keeps_line_numbers(self):
        rows = parse_flat_file(load_bytes("reports", "listings.tsv"))
        self.assertEqual([r["_line_number"] for r in rows], [1, 2])
        self.assertEqual(rows[0]["seller_sku"], "SKU-RED")
        self.assertEqual(rows[0]["asin1"], "B0TEST0001")

    def test_cp1252_fallback_and_bom(self):
        rows = parse_flat_file("item-name\tprice\nCaf\xe9\t1.00\n".encode("cp1252"))
        self.assertEqual(rows[0]["item_name"], "Caf\xe9")
        rows = parse_flat_file("\ufeffitem-name\tprice\nA\t1.00\n".encode("utf-8"))
        self.assertEqual(rows[0]["item_name"], "A")

    def test_settlement_summary_row_merged_not_emitted(self):
        rows = apply_settlement_header(parse_flat_file(load_bytes("reports", "settlement.tsv")))
        self.assertEqual(len(rows), 5)
        self.assertTrue(all(r["transaction_type"] for r in rows))
        self.assertTrue(all(r["currency"] == "USD" for r in rows))
        self.assertTrue(all(r["deposit_date"] == "2025-03-17 00:00:00 UTC" for r in rows))
        self.assertEqual([r["_line_number"] for r in rows], [2, 3, 4, 5, 6])
        refund_lines = [r for r in rows if r["transaction_type"] == "Refund"]
        self.assertEqual({r["order_item_code"] for r in refund_lines}, {"10000000000001"})


class ReportLifecycleTests(unittest.TestCase):
    def test_done_downloads_and_decompresses(self):
        client = report_client("DONE", compression="GZIP")
        sleeps = []
        result = request_and_download(client, FBA_RETURNS, ["ATVPDKIKX0DER"], datetime(2025, 3, 1, tzinfo=UTC),
                                      datetime(2025, 3, 2, tzinfo=UTC), sleep=sleeps.append)
        self.assertEqual(result.status, "SUCCEEDED")
        self.assertEqual(result.raw_bytes, b"a\tb\n1\t2\n")
        self.assertEqual(len(sleeps), 1)
        body = client.calls[0][3]
        self.assertEqual(body["dataStartTime"], "2025-03-01T00:00:00Z")

    def test_cancelled_is_no_data(self):
        result = request_and_download(report_client("CANCELLED"), FBA_RETURNS, ["X"], None, None, sleep=lambda s: None)
        self.assertEqual(result.status, "NO_DATA")

    def test_fatal_raises(self):
        with self.assertRaises(ReportFailedError):
            request_and_download(report_client("FATAL"), FBA_RETURNS, ["X"], None, None, sleep=lambda s: None)

    def test_list_settlement_reports_pages(self):
        client = ScriptedClient({("GET", f"{P}/reports"): [
            {"reports": [{"reportId": "S1"}], "nextToken": "n2"},
            {"reports": [{"reportId": "S2"}]},
        ]})
        reports = list_settlement_reports(client, datetime(2025, 3, 1, tzinfo=UTC))
        self.assertEqual([r["reportId"] for r in reports], ["S1", "S2"])
        self.assertEqual(client.calls[1][2], {"nextToken": "n2"})


class CatalogTests(unittest.TestCase):
    def test_enrich_and_skip_unknown(self):
        client = ScriptedClient({
            ("GET", "/catalog/2022-04-01/items/B0TEST0001"): [load_json("sp_api", "catalog_B0TEST0001.json")],
            ("GET", "/catalog/2022-04-01/items/B0MISSING1"): [SpApiError("not found", 404)],
        })
        records, raw = catalog.enrich_asins(client, ["B0TEST0001", "B0MISSING1"], "ATVPDKIKX0DER")
        self.assertEqual(records, [{"asin": "B0TEST0001", "marketplace_id": "ATVPDKIKX0DER", "brand": "TestBrand",
                                    "item_name": "Test widget red", "category": "Widgets"}])
        self.assertEqual(len(raw), 1)

    def test_other_errors_propagate(self):
        client = ScriptedClient({("GET", "/catalog/2022-04-01/items/B0X"): [SpApiError("boom", 400)]})
        with self.assertRaises(SpApiError):
            catalog.enrich_asins(client, ["B0X"], "ATVPDKIKX0DER")


if __name__ == "__main__":
    unittest.main()
