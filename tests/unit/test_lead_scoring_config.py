"""Config validation, the samples guard and the shipped rules (TES-1, AC-4, AC-6, AC-7, AC-11). No Spark needed."""

import copy
import re
import unittest

from . import lead_scoring_support as support

from lead_scoring import config  # noqa: E402  (path set by lead_scoring_support)
from lead_scoring.notes import KEYWORD_ORDER, keyword_pattern  # noqa: E402


def first_match(text, rules, key):
    """Python mirror of features._first_match, to check the shipped regexes."""
    for rule in rules:
        if text and re.search(f"(?i){rule['pattern']}", text):
            return rule[key]
    return "Unknown"


class ShippedConfigTests(unittest.TestCase):
    def setUp(self):
        self.rules = support.rules()
        self.map = support.column_map()

    def test_shipped_files_validate(self):
        self.assertEqual(self.rules["scoring_version"], "1.0.0")
        self.assertEqual(sum(self.rules["max_points"].values()), 100)
        self.assertEqual(config.SCORING_VERSION, "1.0.0")
        self.assertEqual(set(self.map), set(config.LOGICAL_FIELDS))
        self.assertEqual(self.map["full_name"]["headers"], ["first_name", "last_name"])

    def test_pii_fields(self):
        self.assertEqual(config.pii_headers(self.map), ["email", "first_name", "last_name", "phone"])
        self.assertFalse(self.map["job_title"]["pii"])

    def test_seniority_rules(self):  # AC-4
        cases = {
            "Chief Revenue Officer": "C-level", "Founder & CEO": "C-level", "President": "C-level",
            "VP Sales": "VP", "Vice President of Sales": "VP", "Head of Marketing / Director": "Director",
            "Account Manager": "Manager", "Software Engineer": "Individual contributor",
            "Account Executive": "Individual contributor", "": "Unknown", None: "Unknown", "asdf": "Unknown",
        }
        for title, level in cases.items():
            with self.subTest(title=title):
                self.assertEqual(first_match(title, self.rules["seniority_rules"], "level"), level)

    def test_function_rules(self):  # AC-4
        cases = {"VP Sales": "Sales", "Head of Marketing": "Marketing", "IT Manager": "IT", "CTO": "IT",
                 "COO": "Operations", "Director of Finance": "Finance", "Chief Executive Officer": "Executive",
                 "asdf": "Unknown"}
        for title, function in cases.items():
            with self.subTest(title=title):
                self.assertEqual(first_match(title, self.rules["function_rules"], "function"), function)

    def test_notes_keywords_priority(self):  # AC-6
        def signal(text):
            for name in KEYWORD_ORDER:
                if re.search(keyword_pattern(self.rules["notes"]["keywords"][name]), text):
                    return name
            return "Neutral"

        self.assertEqual(signal("Not interested, uses a competitor"), "Negative")
        self.assertEqual(signal("Asked for pricing and a demo"), "High")
        self.assertEqual(signal("Interested, follow up in Q3"), "Medium")
        self.assertEqual(signal("Just browsing"), "Low")
        self.assertEqual(signal("Nice chat about the weather"), "Neutral")
        self.assertEqual(signal("Rendemo"), "Neutral")  # whole words only


class ValidatorTests(unittest.TestCase):
    def setUp(self):
        self.rules = support.rules()

    def assertInvalid(self, rules, fragment):
        with self.assertRaises(ValueError) as ctx:
            config.validate_scoring_rules(rules)
        self.assertIn(fragment, str(ctx.exception))

    def mutate(self, fn):
        rules = copy.deepcopy(self.rules)
        fn(rules)
        return rules

    def test_unknown_and_missing_keys(self):
        self.assertInvalid(self.mutate(lambda r: r.update(extra=1)), "unknown top-level keys")
        self.assertInvalid(self.mutate(lambda r: r.pop("tiers")), "missing top-level keys")

    def test_max_points_must_total_100(self):
        self.assertInvalid(self.mutate(lambda r: r["max_points"].update(notes=30)), "add up to 100")

    def test_overlapping_or_unordered_tiers(self):
        self.assertInvalid(self.mutate(lambda r: r["tiers"].update(Warm=70)), "strictly descending")
        self.assertInvalid(self.mutate(lambda r: r["tiers"].update(Cold=5)), "Cold at 0")
        self.assertInvalid(self.mutate(lambda r: r.update(tiers={"Warm": 40, "Hot": 70, "Cold": 0})), "in that order")

    def test_invalid_regex(self):
        self.assertInvalid(self.mutate(lambda r: r["seniority_rules"][0].update(pattern="(ceo")), "invalid regex")

    def test_unknown_notes_signal(self):
        self.assertInvalid(self.mutate(lambda r: r["notes"]["keywords"].update(Hot=["x"])), "notes.keywords")
        self.assertInvalid(self.mutate(lambda r: r["notes"]["points"].update(Super=30)), "notes.points")

    def test_title_points_over_max(self):
        self.assertInvalid(self.mutate(lambda r: r["seniority_points"].update({"C-level": 35})), "max_points.title")

    def test_version_must_be_semver(self):
        self.assertInvalid(self.mutate(lambda r: r.update(scoring_version="v1")), "semver")

    def test_column_map_errors(self):
        raw = support.load_yaml("config", "source_column_map.yml")
        bad = copy.deepcopy(raw)
        bad["fields"]["shoe_size"] = {"source_header": "shoe_size"}
        with self.assertRaisesRegex(ValueError, "unknown logical fields"):
            config.validate_column_map(bad)
        bad = copy.deepcopy(raw)
        bad["fields"]["company_size"]["type"] = "float"
        with self.assertRaisesRegex(ValueError, "type must be one of"):
            config.validate_column_map(bad)
        bad = copy.deepcopy(raw)
        for f in ("lead_id", "email", "website"):
            bad["fields"][f]["source_header"] = None
        with self.assertRaisesRegex(ValueError, "lead_key"):
            config.validate_column_map(bad)


class CatalogGuardTests(unittest.TestCase):  # AC-11
    def test_samples_rejected(self):
        for name in ("samples", "SAMPLES", "", "a.b", "x; DROP"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                config.assert_target_catalog(name)
        config.assert_target_catalog("lead_dev")

    def test_bundle_never_targets_samples(self):
        bundle = support.load_yaml("databricks.yml")
        self.assertNotIn("default", bundle["variables"]["catalog"])  # chosen per deployment (open question 2)
        for target in bundle["targets"].values():
            catalog = (target.get("variables") or {}).get("catalog", "")
            self.assertNotEqual(str(catalog).lower(), "samples")


if __name__ == "__main__":
    unittest.main()
