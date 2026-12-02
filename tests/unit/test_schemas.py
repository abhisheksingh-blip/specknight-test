"""Contract tests: documented columns (AC-1), PII handling (AC-9), bundle shape (AC-6/7, AC-11)."""

import os
import re
import unittest

import yaml

from amazon_sales import schemas
from amazon_sales.extract.run_log import EXTRACT_RUNS_COLUMNS

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BUYER_COLUMN = re.compile(r"^(ship_(?!country$)|buyer|email|phone|address)")  # country is not an identifier


def _read(*parts):
    with open(os.path.join(REPO, *parts), encoding="utf-8") as fh:
        return fh.read()


def _all_tables():
    tables = {f"bronze_{d}": schemas.bronze_columns(d) for d in schemas.BRONZE_TABLES}
    tables.update({k: v[1] for k, v in schemas.CURATED_TABLES.items()})
    tables.update({k: v[1] for k, v in schemas.REPORTING_TABLES.items()})
    tables["quarantine"] = schemas.QUARANTINE
    tables["load_audit"] = schemas.LOAD_AUDIT
    return tables


class SchemaDocumentationTests(unittest.TestCase):
    def test_every_column_has_a_comment_and_unique_name(self):
        for table, cols in _all_tables().items():
            names = [c.name for c in cols]
            self.assertEqual(len(names), len(set(names)), table)
            for c in cols:
                self.assertTrue(c.comment and c.comment.strip(), f"{table}.{c.name} has no comment")

    def test_curated_contract_columns(self):
        self.assertEqual(
            [c.name for c in schemas.ORDER_ITEMS][:4],
            ["amazon_order_id", "order_item_id", "marketplace_id", "seller_account"],
        )
        non_null = {c.name for c in schemas.ORDER_ITEMS if not c.nullable}
        self.assertEqual(non_null, {"amazon_order_id", "order_item_id", "marketplace_id", "seller_account",
                                    "purchase_date", "purchase_date_local"})
        for cols in (schemas.ORDER_ITEMS, schemas.PRODUCTS, schemas.RETURNS, schemas.SETTLEMENT_TRANSACTIONS):
            self.assertTrue({"_extract_run_id", "_source_file", "_ingested_at", "_updated_at"} <= {c.name for c in cols})

    def test_dashboard_tables_have_no_buyer_columns(self):
        for cols in (schemas.ORDERS, schemas.DAILY_SALES, schemas.REFUNDS):
            self.assertFalse([c.name for c in cols if BUYER_COLUMN.match(c.name)])
        self.assertNotIn("customer_comments", {c.name for c in schemas.RETURNS})

    def test_pii_columns_masked_in_ddl(self):
        ddl = schemas.ddl(schemas.ORDER_ITEMS, "amazon_sales.raw.mask_pii")
        self.assertRegex(ddl, r"ship_postal_code STRING COMMENT '[^']+' MASK amazon_sales\.raw\.mask_pii")
        self.assertEqual(ddl.count(" MASK "), 1)
        fba = schemas.ddl(schemas.bronze_columns("returns_fba"), "m.f")
        self.assertIn("customer_comments STRING COMMENT 'As received: Free-text customer comment", fba)
        self.assertIn("MASK m.f", fba)

    def test_control_table_sql_matches_python_definitions(self):
        sql = _read("sql", "governance", "01_control_tables.sql")
        for name, type_ in EXTRACT_RUNS_COLUMNS:
            self.assertRegex(sql, rf"\n  {name} {type_.upper()}( NOT NULL)? COMMENT '")
        for c in schemas.LOAD_AUDIT:
            self.assertRegex(sql, rf"\n  {c.name} {c.type.upper()}{'' if c.nullable else ' NOT NULL'} COMMENT '")


class BundleTests(unittest.TestCase):
    def setUp(self):
        self.job = yaml.safe_load(_read("resources", "amazon_sales_refresh.job.yml"))["resources"]["jobs"][
            "amazon_sales_refresh"]
        self.bundle = yaml.safe_load(_read("databricks.yml"))

    def test_task_graph(self):
        deps = {t["task_key"]: [d["task_key"] for d in t.get("depends_on", [])] for t in self.job["tasks"]}
        self.assertEqual(deps["promote_landing"], ["extract_orders", "extract_reports", "extract_catalog"])
        for extract in ("extract_orders", "extract_reports", "extract_catalog"):
            self.assertEqual(deps[extract], ["setup_governance_tags"])
        self.assertEqual(deps["refresh_pipeline"], ["promote_landing"])
        self.assertEqual(deps["quality_checks"], ["refresh_pipeline"])
        self.assertEqual(deps["purge_expired_pii"], ["quality_checks"])

    def test_operational_settings(self):
        self.assertEqual(self.job["max_concurrent_runs"], 1)
        self.assertEqual(self.job["schedule"]["timezone_id"], "UTC")
        self.assertEqual(self.job["email_notifications"]["on_failure"], "${var.alert_recipients}")
        self.assertEqual(self.job["health"]["rules"][0]["value"], 7200)
        retries = {t["task_key"]: t.get("max_retries", 0) for t in self.job["tasks"]}
        self.assertEqual(retries["extract_orders"], 2)
        self.assertEqual(self.bundle["targets"]["prod"]["mode"], "production")
        self.assertIn("service_principal_name", self.bundle["targets"]["prod"]["run_as"])

    def test_wheel_entry_points_exist(self):
        pyproject = _read("pyproject.toml")
        for task in self.job["tasks"]:
            if "python_wheel_task" in task:
                self.assertIn(f'\n{task["python_wheel_task"]["entry_point"]} = "', pyproject)

    def test_no_reference_to_samples_or_existing_dashboard(self):
        pattern = re.compile(r"samples\.|01f1e82454e910b7815284a7386ab138")
        for folder in ("resources", "src", "sql"):
            for dirpath, _, files in os.walk(os.path.join(REPO, folder)):
                for name in files:
                    if name.endswith((".py", ".sql", ".yml")):
                        with open(os.path.join(dirpath, name), encoding="utf-8") as fh:
                            self.assertIsNone(pattern.search(fh.read()), os.path.join(dirpath, name))
        self.assertIsNone(pattern.search(_read("databricks.yml")))


if __name__ == "__main__":
    unittest.main()
