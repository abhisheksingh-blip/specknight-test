"""Local-Spark tests of the curated projections, latest-wins semantics and daily_sales.

Skipped when only Spark Connect (databricks-connect) is installed; run with
``pip install pyspark==3.5.0`` and Java 17.
"""

import datetime as dt
import json
import unittest
from decimal import Decimal

from amazon_sales import schemas
from amazon_sales.extract import marketplaces
from amazon_sales.extract.landing import ALLOWLISTS, allowlist_fields
from amazon_sales.extract.reports import apply_settlement_header, parse_flat_file

from .helpers import load_bytes, require_spark


def bronze_df(spark, dataset, rows, ingested_at=dt.datetime(2025, 3, 20, 5, 0)):
    """Build a bronze-shaped DataFrame from raw rows (allowlisted like the extractor does)."""
    cols = schemas.bronze_columns(dataset)
    data = []
    for i, raw in enumerate(rows, start=1):
        rec = allowlist_fields(dataset, raw)
        lineage = {"_line_number": raw.get("_line_number", i), "_extract_run_id": raw.get("_extract_run_id", "e1"),
                   "_marketplace_id": raw.get("_marketplace_id", "ATVPDKIKX0DER"), "_seller_account": "default",
                   "_source_file": "/Volumes/x/normalized/f.jsonl", "_ingested_at": raw.get("_ingested_at", ingested_at)}
        data.append(tuple(rec.get(c.name, lineage.get(c.name)) for c in cols))
    return spark.createDataFrame(data, ", ".join(f"{c.name} {c.type}" for c in cols))


def order_line(**kw):
    base = {"amazon_order_id": "111-1", "order_item_id": "1", "purchase_date": "2025-03-01T06:30:00Z",
            "last_update_date": "2025-03-01T07:00:00Z", "order_status": "Pending", "marketplace_id": "ATVPDKIKX0DER",
            "seller_sku": "SKU-RED", "asin": "B0TEST0001", "quantity_ordered": "2", "item_price": "25.00",
            "currency_code": "USD", "ship_postal_code": "98101", "is_business_order": "false"}
    base.update(kw)
    return base


class TransformTests(unittest.TestCase):
    def setUp(self):
        self.spark = require_spark(self)
        from amazon_sales import transforms

        self.t = transforms

    def items(self, rows):
        return self.t.project_order_items(bronze_df(self.spark, "order_lines", rows), marketplaces.time_zone_by_id())

    def test_order_item_projection(self):
        [row] = self.items([order_line()]).collect()
        self.assertEqual(row["item_price"], Decimal("25.00"))
        self.assertEqual(row["quantity_ordered"], 2)
        self.assertEqual(row["purchase_date_local"], dt.date(2025, 2, 28))  # 06:30Z is 22:30 PST the day before
        self.assertFalse(row["is_business_order"])
        self.assertEqual(self.items([order_line()]).schema["item_price"].dataType.simpleString(), "decimal(18,2)")

    def test_reject_reason_on_bad_amount(self):
        df = self.t.with_reject_reason(bronze_df(self.spark, "order_lines", [order_line(item_price="12,34")]),
                                       "order_lines", ["USD"])
        self.assertEqual(df.first()["reject_reason"], "unparseable_amount")

    def test_latest_status_wins(self):
        rows = [
            order_line(order_status="Pending", last_update_date="2025-03-01T07:00:00Z"),
            order_line(order_status="Canceled", last_update_date="2025-03-03T07:00:00Z"),
            order_line(order_status="Shipped", last_update_date="2025-03-02T07:00:00Z"),
        ]
        latest = self.t.latest_by_key(self.items(rows), ["amazon_order_id", "order_item_id"],
                                      ["last_update_date", "_ingested_at"])
        self.assertEqual([r["order_status"] for r in latest.collect()], ["Canceled"])

    def test_quarantine_payload_has_no_pii(self):
        checked = self.t.with_reject_reason(
            bronze_df(self.spark, "order_lines", [order_line(amazon_order_id=None)]), "order_lines", ["USD"])
        [q] = self.t.quarantine_rows(checked, "order_lines", ["amazon_order_id", "order_item_id"],
                                     ["ship_postal_code"]).collect()
        self.assertEqual(q["reject_reason"], "missing_order_id")
        self.assertNotIn("ship_postal_code", json.loads(q["payload"]))
        self.assertEqual(q["business_key"], "|1")

    def test_return_id_is_deterministic(self):
        fba_rows = parse_flat_file(load_bytes("reports", "returns_fba.tsv"))
        a = self.t.project_returns_fba(bronze_df(self.spark, "returns_fba", fba_rows)).first()
        b = self.t.project_returns_fba(bronze_df(self.spark, "returns_fba", fba_rows,
                                                 dt.datetime(2025, 3, 21))).first()
        self.assertEqual(a["return_id"], b["return_id"])
        self.assertEqual(len(a["return_id"]), 64)
        self.assertNotIn("customer_comments", a.asDict())

    def settlement(self):
        rows = apply_settlement_header(parse_flat_file(load_bytes("reports", "settlement.tsv")))
        return self.t.project_settlement(bronze_df(self.spark, "settlement", rows))

    def test_refunds_split_principal_tax_fees(self):
        [r] = self.t.refunds_from_settlement(self.settlement(), marketplaces.time_zone_by_name()).collect()
        self.assertEqual((r["refund_principal"], r["refund_tax"], r["refund_fees"], r["refund_total"]),
                         (Decimal("-10.00"), Decimal("-1.00"), Decimal("0.50"), Decimal("-10.50")))
        self.assertEqual((r["amazon_order_id"], r["order_item_id"]), ("111-0000001-0000001", "10000000000001"))
        self.assertEqual(r["posted_date_local"], dt.date(2025, 3, 5))

    def test_daily_sales_excludes_cancelled_and_nets_refunds(self):
        items = self.items([
            order_line(amazon_order_id="111-0000001-0000001", order_item_id="10000000000001", order_status="Shipped",
                       purchase_date="2025-03-05T20:00:00Z"),
            order_line(amazon_order_id="111-9", order_item_id="9", order_status="Canceled",
                       purchase_date="2025-03-05T20:00:00Z"),
            order_line(amazon_order_id="222-1", order_item_id="5", marketplace_id="A2EUQ1WTGCTBG2",
                       currency_code="CAD", purchase_date="2025-03-05T20:00:00Z"),
        ])
        refunds = self.t.refunds_from_settlement(self.settlement(), marketplaces.time_zone_by_name())
        products = self.spark.createDataFrame(
            [("ATVPDKIKX0DER", "SKU-RED", "B0TEST0001", "Test widget red")],
            "marketplace_id string, seller_sku string, asin string, product_title string")
        out = self.t.daily_sales(items, refunds, products, marketplaces.currency_by_id(), marketplaces.id_by_name())
        self.assertEqual(out.columns, [c.name for c in schemas.DAILY_SALES])
        rows = {(r["currency_code"], r["marketplace_id"]): r for r in out.collect()}
        us = rows[("USD", "ATVPDKIKX0DER")]
        self.assertEqual(us["orders_count"], 1)
        self.assertEqual(us["gross_item_sales"], Decimal("25.00"))
        self.assertEqual(us["refund_amount"], Decimal("-10.00"))
        self.assertEqual(us["net_item_sales"], Decimal("15.00"))
        self.assertEqual(us["product_title"], "Test widget red")
        self.assertIn(("CAD", "A2EUQ1WTGCTBG2"), rows)

    def test_orders_from_items(self):
        rows = [order_line(order_item_id="1", item_price="25.00"), order_line(order_item_id="2", item_price="5.00")]
        [o] = self.t.orders_from_items(self.items(rows)).collect()
        self.assertEqual((o["item_count"], o["units_ordered"], o["item_sales_amount"]), (2, 4, Decimal("30.00")))
        self.assertNotIn("ship_postal_code", o.asDict())

    def test_all_bronze_datasets_have_allowlists(self):
        self.assertEqual(set(ALLOWLISTS), set(schemas.BRONZE_TABLES))


if __name__ == "__main__":
    unittest.main()
