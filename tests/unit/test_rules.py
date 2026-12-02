import unittest

from amazon_sales.extract import marketplaces
from amazon_sales.quality import rules

from .helpers import require_spark

ALLOWED = ["USD"]


class MarketplaceTests(unittest.TestCase):
    def test_lookups(self):
        self.assertEqual(marketplaces.currency_for("ATVPDKIKX0DER"), "USD")
        self.assertEqual(marketplaces.endpoint_for("A1PA6795UKMFR9"), marketplaces.EU)
        self.assertEqual(marketplaces.allowed_currencies(["A1PA6795UKMFR9", "A13V1IB3VIYZZH", "A1F83G8C2ARO7P"]),
                         ["EUR", "GBP"])
        self.assertEqual(marketplaces.time_zone_by_name()["Amazon.com"], "America/Los_Angeles")

    def test_unknown_marketplace_is_explicit(self):
        with self.assertRaisesRegex(KeyError, "Unknown Amazon marketplace"):
            marketplaces.get("NOPE")

    def test_parse_ids(self):
        self.assertEqual(marketplaces.parse_ids(" a, ,b "), ["a", "b"])


class RuleDefinitionTests(unittest.TestCase):
    def test_order_line_rules_in_design_order(self):
        self.assertEqual(
            list(rules.rules_for("order_lines", ALLOWED)),
            ["missing_order_id", "missing_order_item_id", "missing_purchase_date", "unparseable_amount",
             "unknown_currency"],
        )

    def test_every_dataset_has_rules(self):
        for dataset in rules.DATASETS:
            self.assertTrue(rules.rules_for(dataset, ALLOWED))

    def test_reject_reason_is_case_in_rule_order(self):
        expr = rules.reject_reason_expr("order_lines", ALLOWED)
        self.assertTrue(expr.startswith("CASE WHEN"))
        self.assertLess(expr.index("'missing_order_id'"), expr.index("'unknown_currency'"))
        self.assertTrue(expr.endswith("ELSE CAST(NULL AS STRING) END"))

    def test_invalid_inputs_rejected(self):
        with self.assertRaises(ValueError):
            rules.rules_for("nope", ALLOWED)
        with self.assertRaises(ValueError):
            rules.rules_for("order_lines", [])
        with self.assertRaises(ValueError):
            rules.rules_for("order_lines", ["US'D"])


def _order_line(**overrides):
    row = {
        "amazon_order_id": "111-1", "order_item_id": "1", "purchase_date": "2025-03-01T06:30:00Z",
        "marketplace_id": "ATVPDKIKX0DER", "currency_code": "USD",
        **{c: "1.00" for c in rules.ORDER_MONEY_COLUMNS},
    }
    row.update(overrides)
    return row


class RuleEvaluationTests(unittest.TestCase):
    """Evaluates the SQL predicates on local Spark (skipped when it is unavailable)."""

    def _reasons(self, dataset, rows, allowed=ALLOWED):
        spark = require_spark(self)
        columns = sorted({k for r in rows for k in r})
        df = spark.createDataFrame([tuple(r.get(c) for c in columns) for r in rows],
                                   ", ".join(f"{c} string" for c in columns))
        return [r[0] for r in df.selectExpr(rules.reject_reason_expr(dataset, allowed)).collect()]

    def test_order_line_rules(self):
        rows = [
            _order_line(),
            _order_line(amazon_order_id=" "),
            _order_line(order_item_id=None),
            _order_line(purchase_date="not a date"),
            _order_line(item_price="12,34"),
            _order_line(currency_code="EUR"),
            _order_line(amazon_order_id=None, purchase_date=None),  # first failing rule wins
            _order_line(item_price=None, item_tax=None, currency_code=None),  # pending order, no price
        ]
        self.assertEqual(
            self._reasons("order_lines", rows),
            [None, "missing_order_id", "missing_order_item_id", "missing_purchase_date", "unparseable_amount",
             "unknown_currency", "missing_order_id", None],
        )

    def test_currency_must_match_marketplace(self):
        rows = [_order_line(currency_code="EUR")]
        self.assertEqual(self._reasons("order_lines", rows, ["USD", "EUR"]), ["unknown_currency"])

    def test_settlement_order_id_only_required_for_orders_and_refunds(self):
        base = {"settlement_id": "9", "amount": "-1.00", "currency_code": "USD", "amazon_order_id": None}
        rows = [dict(base, transaction_type="other-transaction"), dict(base, transaction_type="Refund")]
        self.assertEqual(self._reasons("settlement", rows), [None, "missing_order_id"])


if __name__ == "__main__":
    unittest.main()
