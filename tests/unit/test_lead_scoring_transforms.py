"""Lead scoring transformations: standardise, features, notes signal, scoring, silver routing (TES-1).

ColumnBuildTests run everywhere. The Spark tests evaluate the Columns on local Spark and are
skipped when only Spark Connect (databricks-connect) is installed; run with
``pip install pyspark==3.5.0`` and Java 17.
"""

import datetime as dt
import unittest

from . import lead_scoring_support as support
from .helpers import require_spark

from pyspark.sql import functions as F  # noqa: E402

from lead_scoring import features, notes, scoring, standardize  # noqa: E402

# Expected outcome of tests/fixtures/leads_sample.csv (25 data rows) read with plain Spark CSV,
# where the extra field of L020 is dropped (Auto Loader routes it to _rescued_data instead).
FIXTURE_ROWS = 25
FIXTURE_REJECTS = {"missing_key": 1, "unparseable_value": 1, "duplicate_key": 1}


class ColumnBuildTests(unittest.TestCase):
    """Every Column builder accepts the shipped rules (no Spark session needed)."""

    def test_build_all_columns(self):
        rules = support.rules()
        c = F.col("x")
        built = [
            standardize.clean_text(c, "title"), standardize.normalise_domain(c),
            standardize.build_lead_key(c, c, c, c), standardize.unparseable(c, "integer_range"),
            features.seniority_level(c, rules), features.job_function(c, rules),
            features.has_valid_website(c, rules), features.company_size_band(c, rules),
            notes.keyword_notes_signal(c, rules), notes.notes_hash(c), notes.build_ai_prompt(c),
            notes.normalise_ai_signal(c, notes.keyword_notes_signal(c, rules)), notes.ai_response_text(c),
            scoring.title_points(c, c, rules), scoring.priority_tier(c, rules), scoring.notes_points(c, rules),
        ]
        self.assertEqual(len(built), 16)

    def test_ai_query_expr(self):
        expr = notes.ai_query_expr("databricks-claude-sonnet-4", "_prompt")
        self.assertTrue(expr.startswith("ai_query('databricks-claude-sonnet-4', _prompt, responseFormat => '"))
        self.assertTrue(expr.endswith("failOnError => false)"))
        with self.assertRaises(ValueError):
            notes.ai_query_expr("x'); DROP", "_prompt")

    def test_snake_case(self):
        self.assertEqual(standardize.snake_case("Job Title"), "job_title")
        self.assertEqual(standardize.snake_case(" Phone 1 "), "phone_1")
        self.assertEqual(standardize.snake_case("Lead ID"), "lead_id")


class SparkCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = require_spark(cls)
        cls.rules = support.rules()
        cls.map = support.column_map()

    def values(self, data, column, schema="x string"):
        df = self.spark.createDataFrame([(v,) for v in data], schema)
        return [r[0] for r in df.select(column.alias("out")).collect()]


class StandardizeTests(SparkCase):  # AC-3, AC-5
    def test_clean_text_trims_and_cases(self):
        self.assertEqual(self.values(["  ada   LOVELACE ", "", None], standardize.clean_text(F.col("x"), "title")),
                         ["Ada Lovelace", None, None])
        self.assertEqual(self.values([" Ada@Example.COM "], standardize.clean_text(F.col("x"), "lower")),
                         ["ada@example.com"])

    def test_normalise_domain(self):
        got = self.values(["HTTPS://www.Acme.com/about", "acme.com:8080/x", "not a url", "", None,
                           "http://user@sub.acme.co.uk/?q=1"], standardize.normalise_domain(F.col("x")))
        self.assertEqual(got, ["acme.com", "acme.com", None, None, None, "sub.acme.co.uk"])

    def test_build_lead_key_fallbacks(self):
        df = self.spark.createDataFrame(
            [("L1", "a@x.com", "Ann", "x.com"), (None, "a@x.com", "Ann", "x.com"),
             (None, None, "Ann", "x.com"), (None, None, "Ann", None)],
            "id string, email string, name string, domain string")
        keys = [r[0] for r in df.select(standardize.build_lead_key(
            F.col("id"), F.col("email"), F.col("name"), F.col("domain"))).collect()]
        self.assertEqual(keys[0], "L1")
        self.assertEqual(len(keys[1]), 64)
        self.assertNotEqual(keys[1], keys[2])
        self.assertIsNone(keys[3])

    def test_unparseable(self):
        got = self.values(["51-200", "1,000", "10000+", "lots", "", None],
                          standardize.unparseable(F.col("x"), "integer_range"))
        self.assertEqual(got, [False, False, False, True, False, False])


class FeatureTests(SparkCase):  # AC-4, AC-5
    def test_seniority_levels(self):
        titles = ["Chief Revenue Officer", "VP Sales", "Head of Marketing / Director", "Account Manager",
                  "Software Engineer", "", None, "asdf"]
        got = self.values(titles, features.seniority_level(F.col("x"), self.rules))
        self.assertEqual(got, ["C-level", "VP", "Director", "Manager", "Individual contributor",
                               "Unknown", "Unknown", "Unknown"])

    def test_job_function_unknown(self):
        got = self.values(["VP Sales", "asdf", None], features.job_function(F.col("x"), self.rules))
        self.assertEqual(got, ["Sales", "Unknown", "Unknown"])

    def test_has_valid_website(self):
        got = self.values(["acme.com", "gmail.com", None], features.has_valid_website(F.col("x"), self.rules))
        self.assertEqual(got, [True, False, False])

    def test_company_size_band(self):
        got = self.values(["250", "51-200", "1,000", "10000+", "garbage", None],
                          features.company_size_band(F.col("x"), self.rules))
        self.assertEqual(got, ["201-1000", "51-200", "201-1000", "5000+", "Unknown", "Unknown"])


class NotesTests(SparkCase):  # AC-6, AC-8
    def test_keyword_signal_and_neutral(self):
        got = self.values(["Asked for PRICING", "interested, follow up", "Not interested", "", None, "Weather chat"],
                          notes.keyword_notes_signal(F.col("x"), self.rules))
        self.assertEqual([(r["signal"], r["reason"]) for r in got], [
            ("High", "Matched 'pricing'"), ("Medium", "Matched 'interested'"), ("Negative", "Matched 'not interested'"),
            ("Neutral", "No notes provided"), ("Neutral", "No notes provided"), ("Neutral", "No intent keywords found"),
        ])

    def test_ai_output_normalisation(self):
        df = self.spark.createDataFrame(
            [('{"signal": "high", "reason": "Asked for a quote"}',), ('{"signal": "Super hot"}',), (None,), ("not json",)],
            "ai string")
        kw = F.struct(F.lit("Medium").alias("signal"), F.lit("Matched 'x'").alias("reason"))
        rows = [r[0] for r in df.select(notes.normalise_ai_signal(F.col("ai"), kw)).collect()]
        self.assertEqual((rows[0]["signal"], rows[0]["reason"], rows[0]["method"]), ("High", "Asked for a quote", "ai_query"))
        for r in rows[1:]:
            self.assertEqual((r["signal"], r["method"]), ("Medium", "keyword_fallback"))

    def test_notes_hash_stable(self):
        got = self.values(["abc", "abc", None, ""], notes.notes_hash(F.col("x")))
        self.assertEqual(got[0], got[1])
        self.assertEqual(got[2], got[3])


def scoring_input(spark, rows):
    return spark.createDataFrame(rows, "seniority_level string, job_function string, has_valid_website boolean, "
                                       "notes_signal string, industry string, company_size_band string, revenue string")


class ScoringTests(SparkCase):  # AC-7, AC-8
    def grid(self):
        rows = []
        for s in ("C-level", "VP", "Director", "Manager", "Individual contributor", "Unknown"):
            for f in ("Sales", "Finance", "Unknown"):
                for n in ("High", "Neutral", "Negative"):
                    rows.append((s, f, n != "Neutral", n, "Software" if f == "Sales" else None,
                                 "201-1000" if n == "High" else "Unknown", "$100M+" if s == "VP" else None))
        return scoring_input(self.spark, rows)

    def test_contributions_sum_to_score(self):
        out = scoring.score_columns(self.grid(), self.rules).collect()
        self.assertEqual(len(out), 54)
        for r in out:
            self.assertEqual(r.title_points + r.company_points + r.website_points + r.notes_points, r.lead_score)
            self.assertTrue(0 <= r.lead_score <= 100)
            self.assertTrue(r.score_drivers)
        top = scoring.score_columns(scoring_input(self.spark, [
            ("C-level", "Sales", True, "High", "Software", "201-1000", "$100M+")]), self.rules).first()
        self.assertEqual((top.title_points, top.company_points, top.website_points, top.notes_points), (40, 25, 10, 25))
        self.assertEqual((top.lead_score, top.priority_tier), (100, "Hot"))
        self.assertTrue(top.score_drivers.startswith("Title: C-level/Sales (40); Company: Software/201-1000 (25); Notes: High (25)"))

    def test_all_unknown(self):
        r = scoring.score_columns(scoring_input(self.spark, [
            ("Unknown", "Unknown", False, "Negative", None, "Unknown", None)]), self.rules).first()
        self.assertEqual((r.lead_score, r.priority_tier, r.score_drivers), (0, "Cold", "No positive signals"))

    def test_company_points_capped(self):
        rules = support.rules()
        rules["company_rules"]["attributes"]["industry"]["values"]["Software"] = 25
        r = scoring.score_columns(scoring_input(self.spark, [
            ("Unknown", "Unknown", False, "Negative", "Software", "201-1000", "$100M+")]), rules).first()
        self.assertEqual(r.company_points, 25)

    def test_tier_boundaries(self):
        df = self.spark.createDataFrame([(39,), (40,), (69,), (70,)], "s int")
        got = [r[0] for r in df.select(scoring.priority_tier(F.col("s"), self.rules)).collect()]
        self.assertEqual(got, ["Cold", "Warm", "Warm", "Hot"])

    def test_deterministic(self):
        from pyspark.testing import assertDataFrameEqual

        assertDataFrameEqual(scoring.score_columns(self.grid(), self.rules), scoring.score_columns(self.grid(), self.rules))


class SilverRoutingTests(SparkCase):  # AC-1, AC-3, AC-10
    def bronze(self):
        raw = (self.spark.read.option("header", "true").option("multiLine", "true").option("escape", '"')
               .csv(support.FIXTURE_CSV))
        raw = raw.toDF(*[standardize.snake_case(c) for c in raw.columns])
        src = raw.columns
        return raw.select(
            "*",
            F.lit(None).cast("string").alias("_rescued_data"),
            F.lit("/Volumes/c/s/landing/ai_lead_scoring/leads_sample.csv").alias("_source_file"),
            F.lit(dt.datetime(2026, 12, 1, 6, 0)).alias("_ingested_at"),
            F.sha2(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("")) for c in src]), 256).alias("_row_hash"),
        )

    def test_fixture_parses(self):
        self.assertEqual(self.bronze().count(), FIXTURE_ROWS)

    def test_validate_leads_routing(self):
        validated = standardize.validate_leads(self.bronze(), self.map, self.rules)
        silver = standardize.silver_rows(validated)
        rejected = standardize.rejected_rows(validated)
        reasons = {r[0]: r[1] for r in rejected.groupBy("reject_reason").count().collect()}
        self.assertEqual(reasons, FIXTURE_REJECTS)
        self.assertEqual(silver.count() + rejected.count(), FIXTURE_ROWS)
        self.assertEqual(silver.select("lead_key").distinct().count(), silver.count())
        self.assertEqual(list(silver.columns), list(standardize.SILVER_COLUMN_NAMES))
        for col in ("seniority_level", "job_function", "has_valid_website", "company_size_band", "notes_hash"):
            self.assertEqual(silver.filter(F.col(col).isNull()).count(), 0, col)
        # rejects keep the original bronze values
        bad = rejected.filter("reject_reason = 'unparseable_value'").first()
        self.assertEqual((bad["company_size"], bad["first_name"]), ("lots", "Dan"))
        carol = silver.filter("source_lead_id = 'L005'").first()
        self.assertEqual((carol.full_name, carol.email, carol.company_domain, carol.seniority_level),
                         ("Carol White", "carol.white@brightpath.example.org", "brightpath.example.org", "Director"))
        self.assertIn('"send the proposal"', carol.notes)

    def test_rescued_rows_rejected(self):
        bronze = self.bronze().withColumn(
            "_rescued_data", F.when(F.col("lead_id") == "L020", F.lit('{"_c13": "EXTRA"}')))
        validated = standardize.validate_leads(bronze, self.map, self.rules)
        reasons = [r[0] for r in validated.filter("lead_key = 'L020'").select("reject_reason").collect()]
        self.assertEqual(reasons, ["rescued_data_present"])


if __name__ == "__main__":
    unittest.main()
