"""Static checks of the lead_scoring bundle, SQL files and dashboard (TES-1, AC-9, AC-11, AC-12). No Spark needed."""

import json
import re
import unittest

from . import lead_scoring_support as support

from lead_scoring import governance, reconcile  # noqa: E402

VIEWS = (
    "gold_leads_by_tier_v", "gold_score_distribution_v", "gold_score_by_seniority_v", "gold_score_by_function_v",
    "gold_score_by_company_attribute_v", "gold_website_share_v", "gold_top_leads_v",
)


def view_columns(sql: str, view: str) -> list[str]:
    """Output column names of a view in gold_views.sql (aliases and plain g./bare columns)."""
    body = sql.split(f"'{view} '", 1)[1].split("EXECUTE IMMEDIATE", 1)[0]
    body = re.sub(r"'\s*\|\|\s*(p\s*\|\|\s*)?'", "", body)  # undo the string concatenation
    select = re.search(r"AS SELECT (.*?) FROM ", body, re.S).group(1)
    cols = []
    depth, part = 0, ""
    for ch in select + ",":
        depth += ch == "("
        depth -= ch == ")"
        if ch == "," and depth == 0:
            part = part.strip()
            m = re.search(r"\bAS (\w+)$", part)
            cols.append(m.group(1) if m else part.split(".")[-1])
            part = ""
        else:
            part += ch
    return cols


class JobTests(unittest.TestCase):
    def setUp(self):
        self.job = support.load_yaml("resources", "lead_scoring_refresh.job.yml")["resources"]["jobs"]["lead_scoring_refresh"]
        self.tasks = {t["task_key"]: t for t in self.job["tasks"]}

    def test_task_chain(self):
        order = ["ingest_bronze_silver", "notes_signal", "build_gold", "gold_views", "apply_governance", "reconcile"]
        self.assertEqual([t["task_key"] for t in self.job["tasks"]], order)
        for prev, key in zip(order, order[1:]):
            self.assertEqual(self.tasks[key]["depends_on"], [{"task_key": prev}])

    def test_retries_timeout_schedule(self):
        for task in self.job["tasks"]:
            self.assertEqual(task["max_retries"], 1)
            self.assertEqual(task["min_retry_interval_millis"], 120000)
        self.assertEqual(self.job["timeout_seconds"], 1800)
        self.assertEqual(self.job["schedule"]["pause_status"], "PAUSED")
        self.assertEqual(self.job["schedule"]["quartz_cron_expression"], "0 0 6 ? * MON")

    def test_serverless_only(self):
        text = support.read("resources", "lead_scoring_refresh.job.yml")
        for key in ("new_cluster", "job_clusters", "existing_cluster_id", "node_type_id"):
            self.assertNotIn(key, text)
        pipeline = support.load_yaml("resources", "lead_scoring.pipeline.yml")["resources"]["pipelines"]
        self.assertTrue(pipeline["lead_scoring_bronze_silver"]["serverless"])
        self.assertFalse(pipeline["lead_scoring_bronze_silver"]["continuous"])

    def test_python_tasks_get_bundle_root_and_catalog(self):
        for key in ("notes_signal", "build_gold", "reconcile"):
            params = self.tasks[key]["spark_python_task"]["parameters"]
            self.assertIn("--bundle-root=${workspace.file_path}", params)
            self.assertIn("--catalog={{job.parameters.catalog}}", params)

    def test_sql_task_parameters_match_files(self):
        for key, path in (("gold_views", "gold_views.sql"), ("apply_governance", "governance.sql")):
            sql = support.read("src", "sql", path)
            used = set(re.findall(r"(?<!:):([a-z_]+)", sql))
            self.assertEqual(set(self.tasks[key]["sql_task"]["parameters"]), used, key)
            self.assertEqual(self.tasks[key]["sql_task"]["warehouse_id"], "${var.warehouse_id}")

    def test_prod_runs_as_service_principal(self):
        bundle = support.load_yaml("databricks.yml")
        self.assertEqual(bundle["bundle"]["name"], "lead_scoring")
        self.assertEqual(bundle["targets"]["prod"]["run_as"], {"service_principal_name": "${var.run_as_sp}"})
        self.assertEqual(bundle["variables"]["warehouse_id"]["default"], "6ccd38a80fc899e0")
        self.assertEqual(bundle["variables"]["notes_method"]["default"], "keyword")

    def test_no_credentials_in_bundle(self):
        for parts in (("databricks.yml",), ("resources", "lead_scoring_refresh.job.yml")):
            self.assertNotRegex(support.read(*parts), r"(?i)(dapi[0-9a-f]|password|token:|secret)")


class SqlTests(unittest.TestCase):
    def setUp(self):
        self.views_sql = support.read("src", "sql", "gold_views.sql")
        self.gov_sql = support.read("src", "sql", "governance.sql")

    def test_every_view_created_with_comment(self):  # AC-9, AC-11
        for view in VIEWS:
            self.assertRegex(self.views_sql, rf"CREATE OR REPLACE VIEW ' \|\| p \|\| '{view} '\s*\n\s*\|\| 'COMMENT ''")

    def test_quotes_balanced(self):
        for name, sql in (("gold_views", self.views_sql), ("governance", self.gov_sql)):
            code = "\n".join(line for line in sql.splitlines() if not line.startswith("--"))
            self.assertEqual(code.count("'") % 2, 0, name)

    def test_pii_masked_in_top_leads(self):  # AC-12
        cols = view_columns(self.views_sql, "gold_top_leads_v")
        for c in ("full_name", "email", "phone"):
            self.assertIn(c, cols)
            self.assertIn(f"mask_pii(s.{c}) AS {c}", self.views_sql)
        self.assertIn("ELSE ''***'' END", self.views_sql)

    def test_consumers_read_gold_only(self):  # AC-12, security NFR
        consumer = re.findall(r"' \|\| p \|\| '(\w+) TO `' \|\| :consumers_group", self.gov_sql)
        self.assertEqual(set(consumer), {"gold_scored_leads", "mask_pii", *VIEWS})
        analyst = set(re.findall(r"' \|\| p \|\| '(\w+) TO `' \|\| :analysts_group", self.gov_sql))
        self.assertTrue({"bronze_leads_raw", "silver_leads", "silver_leads_rejected", *VIEWS} <= analyst)

    def test_names_validated_before_dynamic_sql(self):
        for sql in (self.views_sql, self.gov_sql):
            self.assertLess(sql.index("assert_true("), sql.index("EXECUTE IMMEDIATE"))
            self.assertIn("lower(:catalog) <> 'samples'", sql)


class DashboardTests(unittest.TestCase):  # AC-9
    def setUp(self):
        self.dash = json.loads(support.read("dashboards", "lead_scoring.lvdash.json"))
        self.views_sql = support.read("src", "sql", "gold_views.sql")

    def test_datasets_and_pages(self):
        self.assertEqual([d["name"] for d in self.dash["datasets"]],
                         ["ds_tiers", "ds_score_distribution", "ds_seniority", "ds_function",
                          "ds_company_attributes", "ds_website_share", "ds_top_leads"])
        self.assertEqual([p["displayName"] for p in self.dash["pages"]], ["Overview", "Segments", "Top leads"])

    def test_queries_use_bare_view_names_and_existing_columns(self):
        for ds in self.dash["datasets"]:
            query = "".join(ds["queryLines"])
            m = re.match(r"SELECT (.*) FROM (\w+)( |$)", query)
            self.assertIsNotNone(m, f"{ds['name']}: bare view name expected")
            self.assertIn(m.group(2), VIEWS)
            cols = view_columns(self.views_sql, m.group(2))
            for col in [c.strip() for c in m.group(1).split(",")]:
                self.assertIn(col, cols, f"{ds['name']}: {col} not in {m.group(2)}")

    def test_widgets_bind_to_dataset_fields(self):
        selected = {ds["name"]: [c.strip() for c in re.match(r"SELECT (.*?) FROM", "".join(ds["queryLines"])).group(1).split(",")]
                    for ds in self.dash["datasets"]}
        for page in self.dash["pages"]:
            self.assertEqual(page["layoutVersion"], "GRID_V1")
            for item in page["layout"]:
                w = item["widget"]
                self.assertRegex(w["name"], r"^[A-Za-z0-9_-]+$")
                for q in w.get("queries", []):
                    names = {f["name"] for f in q["query"]["fields"]}
                    for f in q["query"]["fields"]:
                        for ref in re.findall(r"`(\w+)`", f["expression"]):
                            self.assertIn(ref, selected[q["query"]["datasetName"]], w["name"])
                    enc = json.dumps(w["spec"]["encodings"])
                    for field in re.findall(r'"fieldName": "([^"]+)"', enc):
                        self.assertIn(field, names, w["name"])

    def test_rows_fill_the_grid(self):
        for page in self.dash["pages"]:
            cells = {}
            for item in page["layout"]:
                p = item["position"]
                for y in range(p["y"], p["y"] + p["height"]):
                    for x in range(p["x"], p["x"] + p["width"]):
                        self.assertNotIn((x, y), cells, f"{page['name']}: overlap at {(x, y)}")
                        cells[(x, y)] = True
            for y in {y for _, y in cells}:
                self.assertEqual(sum(1 for (_, yy) in cells if yy == y), 12, f"{page['name']} row {y}")

    def test_viewer_credentials(self):  # AC-12
        res = support.load_yaml("resources", "lead_scoring.dashboard.yml")["resources"]["dashboards"]["lead_scoring_analysis"]
        self.assertFalse(res["embed_credentials"])
        self.assertEqual(res["warehouse_id"], "${var.warehouse_id}")
        self.assertEqual(res["dataset_catalog"], "${var.catalog}")


class GovernanceAndReconcileTests(unittest.TestCase):
    def test_pii_tags(self):  # AC-12
        stmts = governance.pii_tag_statements("lead_dev", "lead_scoring", support.column_map(),
                                              ["lead_id", "first_name", "last_name", "email", "job_title"])
        self.assertIn("SET TAG ON COLUMN `lead_dev`.`lead_scoring`.bronze_leads_raw.`email` `pii` = `true`", stmts)
        self.assertIn("SET TAG ON COLUMN `lead_dev`.`lead_scoring`.silver_leads.`phone` `pii` = `true`", stmts)
        self.assertFalse(any("bronze_leads_raw.`phone`" in s for s in stmts))  # not in this file
        self.assertFalse(any("job_title" in s for s in stmts))
        with self.assertRaises(ValueError):
            governance.pii_tag_statements("x`y", "s", support.column_map(), [])

    def test_check_counts(self):  # AC-10
        self.assertTrue(reconcile.check_counts(25, 22, 3, 22))
        self.assertFalse(reconcile.check_counts(25, 22, 2, 22))
        self.assertFalse(reconcile.check_counts(25, 22, 3, 21))
        self.assertTrue(reconcile.check_counts(0, 0, 0, 0))
        self.assertIn("bronze=25", reconcile.mismatch_message(25, 22, 2, 22))


if __name__ == "__main__":
    unittest.main()
