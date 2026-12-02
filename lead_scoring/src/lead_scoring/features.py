"""Job title, company and website features (AC-4, AC-5). Never NULL: unknown -> 'Unknown' / false."""

from __future__ import annotations

from typing import Any

from pyspark.sql import Column
from pyspark.sql import functions as F

UNKNOWN = "Unknown"


def _first_match(col: Column, rules: list[dict[str, Any]], label_key: str) -> Column:
    """CASE WHEN col RLIKE p1 THEN l1 ... ELSE 'Unknown' END; NULL/blank input -> 'Unknown'."""
    expr = None
    for rule in rules:
        cond = F.coalesce(col.rlike(f"(?i){rule['pattern']}"), F.lit(False))
        expr = F.when(cond, F.lit(rule[label_key])) if expr is None else expr.when(cond, F.lit(rule[label_key]))
    return F.lit(UNKNOWN) if expr is None else expr.otherwise(F.lit(UNKNOWN))


def seniority_level(col: Column, rules: dict[str, Any]) -> Column:
    return _first_match(col, rules["seniority_rules"], "level")


def job_function(col: Column, rules: dict[str, Any]) -> Column:
    return _first_match(col, rules["function_rules"], "function")


def has_valid_website(domain_col: Column, rules: dict[str, Any]) -> Column:
    free_mail = [d.lower() for d in rules["website"]["free_mail_domains"]]
    return F.coalesce(domain_col.isNotNull() & ~domain_col.isin(free_mail), F.lit(False))


def company_size_band(col: Column, rules: dict[str, Any]) -> Column:
    """First number of the value ('51-200' -> 51, '1,000' -> 1000) mapped to the configured band."""
    digits = F.regexp_extract(F.regexp_replace(F.coalesce(col, F.lit("")), ",", ""), r"^\s*([0-9]{1,15})", 1)
    size = F.when(digits != "", digits.cast("bigint"))
    expr = None
    for band in rules["company_rules"]["company_size_bands"]:
        cond = size.isNotNull() if band["max"] is None else size <= F.lit(band["max"])
        expr = F.when(cond, F.lit(band["band"])) if expr is None else expr.when(cond, F.lit(band["band"]))
    return expr.otherwise(F.lit(UNKNOWN))
