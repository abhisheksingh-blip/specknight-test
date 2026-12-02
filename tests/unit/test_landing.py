import json
import os
import tempfile
import unittest

from amazon_sales.extract.landing import (
    LINEAGE_FIELDS,
    REDACTED,
    LandingWriter,
    allowlist_fields,
    redact_original,
    snake_case,
    unexpected_fields,
)
from amazon_sales.extract.reports import apply_settlement_header, parse_flat_file

from .helpers import load_bytes, load_json

BUYER_VALUES = ("synthetic-buyer@example.invalid", "Synthetic Buyer", "Synthetic Recipient", "1 Test Street",
                "+1-555-0100")


class AllowlistTests(unittest.TestCase):
    def test_snake_case(self):
        self.assertEqual(snake_case("AmazonOrderId"), "amazon_order_id")
        self.assertEqual(snake_case("amazon-order-id"), "amazon_order_id")
        self.assertEqual(snake_case("Return request date"), "return_request_date")
        self.assertEqual(snake_case("ASIN"), "asin")

    def test_raw_order_loses_buyer_fields(self):
        order = load_json("sp_api", "orders_page1.json")["payload"]["Orders"][0]
        out = allowlist_fields("order_lines", order)
        self.assertEqual(out["amazon_order_id"], "111-0000001-0000001")
        self.assertEqual(out["is_business_order"], "false")
        dumped = json.dumps(out)
        for value in BUYER_VALUES:
            self.assertNotIn(value, dumped)
        self.assertFalse(any(k.startswith("buyer") or "address" in k for k in out))

    def test_report_buyer_columns_dropped(self):
        row = parse_flat_file(load_bytes("reports", "returns_mfn.tsv"))[0]
        self.assertIn("buyer_email", row)
        out = allowlist_fields("returns_mfn", row)
        self.assertNotIn("buyer_email", out)
        self.assertNotIn("buyer_name", out)
        self.assertEqual(out["amazon_order_id"], "111-0000002-0000002")
        self.assertEqual(out["seller_sku"], "SKU-RED")
        self.assertEqual(out["refunded_amount"], "15.00")

    def test_fba_returns_keep_customer_comments_for_masking(self):
        row = parse_flat_file(load_bytes("reports", "returns_fba.tsv"))[0]
        out = allowlist_fields("returns_fba", row)
        self.assertEqual(out["customer_comments"], "synthetic comment")
        self.assertEqual(out["amazon_order_id"], "111-0000001-0000001")


class SchemaDriftTests(unittest.TestCase):
    def test_fixture_reports_have_no_drift(self):
        for dataset, name in (("returns_fba", "returns_fba.tsv"), ("returns_mfn", "returns_mfn.tsv"),
                              ("listings", "listings.tsv")):
            self.assertEqual(unexpected_fields(dataset, parse_flat_file(load_bytes("reports", name))), [], dataset)
        rows = apply_settlement_header(parse_flat_file(load_bytes("reports", "settlement.tsv")))
        self.assertEqual(unexpected_fields("settlement", rows), [])

    def test_new_or_renamed_column_is_drift(self):
        data = load_bytes("reports", "settlement.tsv").replace(b"\tamount\t", b"\tamount-value\t", 1)
        rows = parse_flat_file(data.replace(b"promotion-id", b"promotion-id\tnew-col", 1))
        self.assertEqual(unexpected_fields("settlement", rows), ["amount_value", "new_col"])

    def test_buyer_columns_are_not_drift(self):
        self.assertEqual(unexpected_fields("returns_mfn", [{"buyer_phone_number": "x", "recipient_name": "y"}]), [])


class RedactOriginalTests(unittest.TestCase):
    def test_order_json_loses_buyer_pii(self):
        data = load_bytes("sp_api", "orders_page1.json")
        out = redact_original("e1.json", data).decode()
        for value in BUYER_VALUES + ("98101",):
            self.assertNotIn(value, out)
        doc = json.loads(out)["payload"]["Orders"][0]
        self.assertEqual(doc["BuyerInfo"], REDACTED)
        self.assertEqual(doc["ShippingAddress"]["City"], "SEATTLE")
        self.assertEqual(doc["ShippingAddress"]["PostalCode"], REDACTED)
        self.assertEqual(doc["AmazonOrderId"], "111-0000001-0000001")

    def test_json_without_pii_is_unchanged(self):
        data = load_bytes("sp_api", "catalog_B0TEST0001.json")
        self.assertEqual(redact_original("c.json", data), data)

    def test_tsv_pii_columns_redacted_other_bytes_kept(self):
        fba = load_bytes("reports", "returns_fba.tsv")
        out = redact_original("r.tsv", fba)
        self.assertNotIn(b"synthetic comment", out)
        self.assertEqual(out, fba.replace(b"synthetic comment", REDACTED.encode()))
        mfn = redact_original("m.tsv", load_bytes("reports", "returns_mfn.tsv").replace(b"\n", b"\r\n"))
        for value in (b"Synthetic Buyer", b"synthetic-buyer@example.invalid"):
            self.assertNotIn(value, mfn)
        self.assertIn(b"RMATEST01", mfn)
        self.assertTrue(mfn.endswith(b"[REDACTED]\r\n"))
        settlement = load_bytes("reports", "settlement.tsv")
        self.assertEqual(redact_original("s.tsv", settlement), settlement)

    def test_writer_redacts_originals(self):
        with tempfile.TemporaryDirectory() as root:
            writer = LandingWriter(root, "1")
            path = writer.write_original("returns_fba", "r.tsv", load_bytes("reports", "returns_fba.tsv"))
            writer.promote()
            with open(path, "rb") as fh:
                self.assertNotIn(b"synthetic comment", fh.read())


class LandingWriterTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.writer = LandingWriter(self.root, "123")

    def tearDown(self):
        self.tmp.cleanup()

    def _write(self):
        original = self.writer.write_original("order_lines", "e1.json", b'{"raw": true}')
        lineage = {"_extract_run_id": "e1", "_seller_account": "acct", "_marketplace_id": "ATVPDKIKX0DER",
                   "_original_file": original}
        rows = [{"amazon_order_id": "A", "buyer_email": "x@example.invalid"}, {"amazon_order_id": "B"}]
        return original, self.writer.write_normalized("order_lines", "e1.jsonl", rows, lineage)

    def test_staged_files_invisible_until_promote(self):
        original, (normalized, count) = self._write()
        self.assertEqual(count, 2)
        self.assertFalse(os.path.exists(os.path.join(self.root, "normalized")))
        self.assertFalse(os.path.exists(normalized))
        self.writer.promote()
        self.assertTrue(os.path.exists(normalized))
        self.assertTrue(os.path.exists(original))
        self.assertTrue(normalized.endswith(os.path.join("normalized", "order_lines", "run_id=123", "e1.jsonl")))
        self.assertFalse(os.path.exists(os.path.join(self.root, "_staging", "123")))

    def test_lineage_on_every_line_and_no_pii(self):
        _, (normalized, _) = self._write()
        self.writer.promote()
        with open(normalized, encoding="utf-8") as fh:
            lines = [json.loads(line) for line in fh]
        self.assertEqual([r["_line_number"] for r in lines], [1, 2])
        for r in lines:
            self.assertEqual(r["_extract_run_id"], "e1")
            self.assertTrue(r["_original_file"].endswith("e1.json"))
            self.assertNotIn("buyer_email", r)
            self.assertTrue(set(r) - {"amazon_order_id"} <= set(LINEAGE_FIELDS))

    def test_promote_is_idempotent_and_resumable(self):
        self._write()
        first = self.writer.promote()
        self.assertEqual(len(first), 2)
        self.assertEqual(self.writer.promote(), [])
        # a rerun of a partially promoted run merges into the existing folder
        other = LandingWriter(self.root, "456")
        other.write_original("listings", "a.tsv", b"x")
        os.makedirs(os.path.join(self.root, "original", "listings", "run_id=456"))
        other.promote()
        self.assertTrue(os.path.exists(os.path.join(self.root, "original", "listings", "run_id=456", "a.tsv")))

    def test_invalid_inputs(self):
        with self.assertRaises(ValueError):
            LandingWriter(self.root, "../escape")
        with self.assertRaises(ValueError):
            self.writer.write_normalized("order_lines", "x.jsonl", [], {"_unknown": 1})


if __name__ == "__main__":
    unittest.main()
