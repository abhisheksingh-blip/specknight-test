"""Load and validate config/source_column_map.yml and config/scoring_rules.yml.

Every task and the pipeline call these loaders before writing anything, so a bad config
fails the run with a clear message instead of producing wrong scores.
"""

from __future__ import annotations

import os
import re
from typing import Any

import yaml

LOGICAL_FIELDS = (
    "lead_id", "full_name", "email", "phone", "job_title", "company_name", "website",
    "industry", "company_size", "revenue", "country", "notes",
)
FIELD_TYPES = ("string", "integer", "integer_range")
NOTES_SIGNALS = ("High", "Medium", "Neutral", "Low", "Negative")
SENIORITY_LEVELS = ("C-level", "VP", "Director", "Manager", "Individual contributor", "Unknown")
TIERS = ("Hot", "Warm", "Cold")
FACTORS = ("title", "company", "website", "notes")
COMPANY_ATTRIBUTES = ("industry", "company_size_band", "revenue", "country")

RULE_KEYS = {
    "scoring_version", "max_points", "seniority_rules", "seniority_points", "function_rules",
    "function_points", "company_rules", "website", "notes", "tiers",
}

DEFAULT_CONFIG_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "config"))
_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def assert_target_catalog(catalog: str) -> None:
    """Nothing may be written to the read-only, system-owned ``samples`` catalog (AC-11)."""
    if not catalog or not _NAME.match(catalog):
        raise ValueError(f"catalog must be a plain Unity Catalog name, got {catalog!r}")
    if catalog.lower() == "samples":
        raise ValueError("catalog 'samples' is read-only; set the bundle variable catalog to a writable catalog")


def _read(path: str) -> Any:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _fail(msg: str) -> None:
    raise ValueError(f"invalid lead scoring config: {msg}")


def _check_regex(pattern: Any, where: str) -> None:
    if not isinstance(pattern, str) or not pattern:
        _fail(f"{where}: pattern must be a non-empty string")
    try:
        re.compile(pattern)
    except re.error as exc:
        _fail(f"{where}: invalid regex {pattern!r} ({exc})")


def validate_column_map(raw: Any) -> dict[str, dict[str, Any]]:
    if not isinstance(raw, dict) or set(raw) != {"fields"} or not isinstance(raw["fields"], dict):
        _fail("source_column_map.yml must have exactly one top-level key 'fields'")
    fields = raw["fields"]
    unknown = set(fields) - set(LOGICAL_FIELDS)
    if unknown:
        _fail(f"unknown logical fields {sorted(unknown)}")
    out: dict[str, dict[str, Any]] = {}
    for name in LOGICAL_FIELDS:
        spec = fields.get(name) or {}
        extra = set(spec) - {"source_header", "pii", "type"}
        if extra:
            _fail(f"field {name}: unknown keys {sorted(extra)}")
        header = spec.get("source_header")
        headers = [header] if isinstance(header, str) else list(header or [])
        if not all(isinstance(h, str) and re.match(r"^[a-z0-9_]+$", h) for h in headers):
            _fail(f"field {name}: source_header must be snake_case header(s) or null")
        ftype = spec.get("type", "string")
        if ftype not in FIELD_TYPES:
            _fail(f"field {name}: type must be one of {FIELD_TYPES}")
        out[name] = {"headers": headers, "pii": bool(spec.get("pii", False)), "type": ftype}
    if not (out["lead_id"]["headers"] or out["email"]["headers"] or
            (out["full_name"]["headers"] and out["website"]["headers"])):
        _fail("map lead_id, email or full_name+website so every lead can get a lead_key")
    return out


def validate_scoring_rules(rules: Any) -> dict[str, Any]:
    if not isinstance(rules, dict):
        _fail("scoring_rules.yml must be a mapping")
    unknown, missing = set(rules) - RULE_KEYS, RULE_KEYS - set(rules)
    if unknown:
        _fail(f"unknown top-level keys {sorted(unknown)}")
    if missing:
        _fail(f"missing top-level keys {sorted(missing)}")
    if not re.match(r"^\d+\.\d+\.\d+$", str(rules["scoring_version"])):
        _fail("scoring_version must be a quoted semver string such as '1.0.0'")

    max_points = rules["max_points"]
    if set(max_points) != set(FACTORS) or sum(max_points.values()) != 100:
        _fail(f"max_points must define {FACTORS} and add up to 100")

    for i, rule in enumerate(rules["seniority_rules"]):
        if rule.get("level") not in SENIORITY_LEVELS[:-1]:
            _fail(f"seniority_rules[{i}]: level must be one of {SENIORITY_LEVELS[:-1]}")
        _check_regex(rule.get("pattern"), f"seniority_rules[{i}]")
    if set(rules["seniority_points"]) != set(SENIORITY_LEVELS):
        _fail(f"seniority_points must define exactly {SENIORITY_LEVELS}")

    functions = []
    for i, rule in enumerate(rules["function_rules"]):
        if not rule.get("function") or rule["function"] == "Unknown":
            _fail(f"function_rules[{i}]: function name required (Unknown is reserved)")
        _check_regex(rule.get("pattern"), f"function_rules[{i}]")
        functions.append(rule["function"])
    fp = rules["function_points"]
    if set(fp) != {"target_functions", "target", "other", "unknown"}:
        _fail("function_points needs target_functions, target, other and unknown")
    if not set(fp["target_functions"]) <= set(functions):
        _fail("function_points.target_functions must name functions from function_rules")
    title_max = max(rules["seniority_points"].values()) + max(fp["target"], fp["other"], fp["unknown"])
    if title_max > max_points["title"]:
        _fail(f"seniority + function points can reach {title_max} > max_points.title")

    company = rules["company_rules"]
    if set(company) != {"max_points", "company_size_bands", "attributes"}:
        _fail("company_rules needs max_points, company_size_bands and attributes")
    if company["max_points"] != max_points["company"]:
        _fail("company_rules.max_points must equal max_points.company")
    bands = company["company_size_bands"]
    limits = [b.get("max") for b in bands]
    if not bands or limits[-1] is not None or any(x is None for x in limits[:-1]) or limits[:-1] != sorted(set(limits[:-1])):
        _fail("company_size_bands need ascending, distinct max values and a last band with max null")
    for attr, spec in company["attributes"].items():
        if attr not in COMPANY_ATTRIBUTES:
            _fail(f"company_rules.attributes.{attr}: attribute must be one of {COMPANY_ATTRIBUTES}")
        if set(spec) - {"default", "values"}:
            _fail(f"company_rules.attributes.{attr}: only default and values are allowed")

    website = rules["website"]
    if set(website) != {"valid_points", "free_mail_domains"} or website["valid_points"] > max_points["website"]:
        _fail("website needs valid_points (<= max_points.website) and free_mail_domains")

    notes = rules["notes"]
    if set(notes) != {"keywords", "points"}:
        _fail("notes needs keywords and points")
    if set(notes["points"]) != set(NOTES_SIGNALS):
        _fail(f"notes.points must define exactly {NOTES_SIGNALS}")
    if not set(notes["keywords"]) <= set(NOTES_SIGNALS) - {"Neutral"}:
        _fail(f"notes.keywords signals must be in {NOTES_SIGNALS} (Neutral is the no-match default)")
    if max(notes["points"].values()) > max_points["notes"]:
        _fail("notes.points exceed max_points.notes")

    tiers = rules["tiers"]
    if list(tiers) != list(TIERS):
        _fail(f"tiers must be {TIERS} in that order")
    thresholds = list(tiers.values())
    if thresholds[-1] != 0 or not all(a > b for a, b in zip(thresholds, thresholds[1:])) or thresholds[0] > 100:
        _fail("tier thresholds must be strictly descending, within 0-100, with Cold at 0")
    return rules


def load_column_map(path: str | None = None) -> dict[str, dict[str, Any]]:
    return validate_column_map(_read(path or os.path.join(DEFAULT_CONFIG_DIR, "source_column_map.yml")))


def load_scoring_rules(path: str | None = None) -> dict[str, Any]:
    return validate_scoring_rules(_read(path or os.path.join(DEFAULT_CONFIG_DIR, "scoring_rules.yml")))


def pii_headers(column_map: dict[str, dict[str, Any]]) -> list[str]:
    """Bronze headers that hold contact data (tagged pii=true)."""
    return sorted({h for spec in column_map.values() if spec["pii"] for h in spec["headers"]})


SCORING_VERSION: str = str(load_scoring_rules()["scoring_version"]) if os.path.exists(
    os.path.join(DEFAULT_CONFIG_DIR, "scoring_rules.yml")) else ""
