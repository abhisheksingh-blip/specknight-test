import unittest
from datetime import datetime, timedelta, timezone

from amazon_sales.extract.orders import (
    Window,
    compute_window,
    denormalize,
    extract_order_lines,
    order_unexpected_fields,
)

from .helpers import ScriptedClient, load_json

UTC = timezone.utc
NOW = datetime(2025, 3, 20, 5, 0, tzinfo=UTC)
BACKFILL = datetime(2025, 1, 1, tzinfo=UTC)


def orders_client():
    return ScriptedClient({
        ("GET", "/orders/v0/orders"): [load_json("sp_api", "orders_page1.json"), load_json("sp_api", "orders_page2.json")],
        ("GET", "/orders/v0/orders/111-0000001-0000001/orderItems"): [load_json("sp_api", "order_items_1.json")],
        ("GET", "/orders/v0/orders/111-0000002-0000002/orderItems"): [load_json("sp_api", "order_items_2.json")],
    })


class WindowTests(unittest.TestCase):
    def test_watermark_minus_overlap(self):
        wm = datetime(2025, 3, 19, 4, 55, tzinfo=UTC)
        [w] = compute_window(wm, 48, NOW, BACKFILL)
        self.assertEqual(w.mode, "LastUpdated")
        self.assertEqual(w.start, wm - timedelta(hours=48))
        self.assertEqual(w.end, NOW - timedelta(minutes=5))

    def test_backfill_chunks_of_30_days(self):
        start = NOW - timedelta(minutes=5) - timedelta(days=75)
        windows = compute_window(None, 48, NOW, start)
        self.assertEqual(len(windows), 3)
        self.assertTrue(all(w.mode == "Created" for w in windows))
        self.assertEqual(windows[0].start, start)
        self.assertEqual(windows[-1].end, NOW - timedelta(minutes=5))
        for a, b in zip(windows, windows[1:]):
            self.assertEqual(a.end, b.start)

    def test_manual_window_overrides_watermark(self):
        wm = datetime(2025, 3, 19, tzinfo=UTC)
        windows = compute_window(wm, 48, NOW, BACKFILL, datetime(2025, 2, 1, tzinfo=UTC), datetime(2025, 2, 10, tzinfo=UTC))
        self.assertEqual(windows, [Window(datetime(2025, 2, 1, tzinfo=UTC), datetime(2025, 2, 10, tzinfo=UTC), "Created")])

    def test_no_window_when_caught_up(self):
        self.assertEqual(compute_window(NOW + timedelta(days=3), 48, NOW, BACKFILL), [])


class ExtractOrderLinesTests(unittest.TestCase):
    def test_one_record_per_item_with_header_fields(self):
        client = orders_client()
        window = Window(datetime(2025, 3, 1, tzinfo=UTC), datetime(2025, 3, 19, tzinfo=UTC), "LastUpdated")
        result = extract_order_lines(client, ["ATVPDKIKX0DER"], window)
        self.assertEqual(len(result.records), 3)
        self.assertEqual([r["order_item_id"] for r in result.records],
                         ["10000000000001", "10000000000002", "10000000000003"])
        first = result.records[0]
        self.assertEqual(first["amazon_order_id"], "111-0000001-0000001")
        self.assertEqual(first["order_status"], "Shipped")
        self.assertEqual(first["ship_postal_code"], "98101")
        self.assertEqual(first["item_price"], "25.00")
        self.assertEqual(first["currency_code"], "USD")
        self.assertEqual(first["quantity_ordered"], "2")
        for rec in result.records:
            self.assertFalse(any(k.startswith("buyer") for k in rec))
            self.assertNotIn("Synthetic Buyer", str(rec))
        pending = result.records[2]
        self.assertIsNone(pending["item_price"])
        self.assertIsNone(pending["currency_code"])
        # raw responses kept for the original file
        self.assertEqual(len(result.raw_pages), 4)

    def test_paging_and_parameters(self):
        client = orders_client()
        window = Window(datetime(2025, 3, 1, tzinfo=UTC), datetime(2025, 3, 19, tzinfo=UTC), "LastUpdated")
        extract_order_lines(client, ["ATVPDKIKX0DER"], window)
        order_calls = [c for c in client.calls if c[1] == "/orders/v0/orders"]
        self.assertEqual(order_calls[0][2]["LastUpdatedAfter"], "2025-03-01T00:00:00Z")
        self.assertEqual(order_calls[0][2]["LastUpdatedBefore"], "2025-03-19T00:00:00Z")
        self.assertEqual(order_calls[1][2], {"MarketplaceIds": "ATVPDKIKX0DER", "NextToken": "page-2-token"})

    def test_created_mode_for_backfill(self):
        client = orders_client()
        window = Window(datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 31, tzinfo=UTC), "Created")
        extract_order_lines(client, ["ATVPDKIKX0DER"], window)
        self.assertIn("CreatedAfter", client.calls[0][2])

    def test_mixed_currency_flagged(self):
        rec = denormalize({"AmazonOrderId": "1"}, {"ItemPrice": {"CurrencyCode": "USD", "Amount": "1"},
                                                    "ItemTax": {"CurrencyCode": "CAD", "Amount": "1"}})
        self.assertEqual(rec["currency_code"], "MIXED")

    def test_schema_drift_in_raw_responses(self):
        window = Window(datetime(2025, 3, 1, tzinfo=UTC), datetime(2025, 3, 19, tzinfo=UTC), "LastUpdated")
        result = extract_order_lines(orders_client(), ["ATVPDKIKX0DER"], window)
        self.assertEqual(order_unexpected_fields(result.raw_pages), [])
        page = load_json("sp_api", "order_items_1.json")
        item = page["payload"]["OrderItems"][0]
        item["ItemPrice"] = {"CurrencyCode": "USD", "Value": "25.00"}  # renamed amount
        item["NewField"] = "x"
        self.assertEqual(order_unexpected_fields([{"response": page}]),
                         ["OrderItem.ItemPrice.Value", "OrderItem.NewField"])


if __name__ == "__main__":
    unittest.main()
