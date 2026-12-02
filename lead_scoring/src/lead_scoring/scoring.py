"""Explainable lead score (AC-7, AC-8): four additive factor points, a tier and the score drivers.

lead_score = title_points + company_points + website_points + notes_points (0-100). Pure
Column logic over the configured rules, so the same input always gives the same output.
"""

from __future__ import annotations

from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

POINT_COLUMNS = ("title_points", "company_points", "website_points", "notes_points")
NO_DRIVERS = "No positive signals"


def _lookup(col: Column, mapping: dict[str, int], default: int, case_insensitive: bool = False) -> Column:
    """Points for ``col`` from ``mapping``; NULL -> 0, unmatched -> ``default``."""
    key = F.lower(col) if case_insensitive else col
    expr = F.when(col.isNull(), F.lit(0))
    for value, points in mapping.items():
        expr = expr.when(key == F.lit(str(value).lower() if case_insensitive else str(value)), F.lit(int(points)))
    return expr.otherwise(F.lit(int(default)))


def title_points(seniority: Column, function: Column, rules: dict[str, Any]) -> Column:
    fp = rules["function_points"]
    function_pts = (
        F.when(function == "Unknown", F.lit(fp["unknown"]))
        .when(function.isin(list(fp["target_functions"])), F.lit(fp["target"]))
        .otherwise(F.lit(fp["other"]))
    )
    seniority_pts = _lookup(seniority, rules["seniority_points"], 0)
    return F.least(F.lit(rules["max_points"]["title"]), seniority_pts + function_pts)


def company_points(df: DataFrame, rules: dict[str, Any]) -> Column:
    company = rules["company_rules"]
    total = F.lit(0)
    for attr, spec in company["attributes"].items():
        if attr not in df.columns:
            continue
        col = F.col(attr)
        if attr == "company_size_band":  # 'Unknown' is the band for a missing size
            col = F.when(col != "Unknown", col)
        total = total + _lookup(col, spec.get("values") or {}, spec.get("default", 0), case_insensitive=True)
    return F.least(F.lit(company["max_points"]), total)


def website_points(has_valid_website: Column, rules: dict[str, Any]) -> Column:
    return F.when(F.coalesce(has_valid_website, F.lit(False)), F.lit(rules["website"]["valid_points"])).otherwise(F.lit(0))


def notes_points(signal: Column, rules: dict[str, Any]) -> Column:
    return _lookup(signal, rules["notes"]["points"], 0)


def priority_tier(score: Column, rules: dict[str, Any]) -> Column:
    tiers = list(rules["tiers"].items())
    expr = None
    for name, low in tiers[:-1]:
        expr = F.when(score >= low, F.lit(name)) if expr is None else expr.when(score >= low, F.lit(name))
    return expr.otherwise(F.lit(tiers[-1][0]))


def score_drivers(df: DataFrame) -> Column:
    """'Title: VP/Sales (35); Notes: High (25); Website (10)' - non-zero factors, highest first,
    ties in the order title, company, notes, website."""

    def pts(name: str) -> Column:
        return F.col(name).cast("string")

    def txt(name: str) -> Column:
        return F.coalesce(F.col(name), F.lit("Unknown")) if name in df.columns else F.lit("Unknown")

    labels = [
        ("title_points", F.concat(F.lit("Title: "), txt("seniority_level"), F.lit("/"), txt("job_function"),
                                  F.lit(" ("), pts("title_points"), F.lit(")"))),
        ("company_points", F.concat(F.lit("Company: "), txt("industry"), F.lit("/"), txt("company_size_band"),
                                    F.lit(" ("), pts("company_points"), F.lit(")"))),
        ("notes_points", F.concat(F.lit("Notes: "), txt("notes_signal"), F.lit(" ("), pts("notes_points"), F.lit(")"))),
        ("website_points", F.concat(F.lit("Website ("), pts("website_points"), F.lit(")"))),
    ]
    # sort_array orders structs field by field: -points ascending = points descending, then tie order.
    items = F.array(*[
        F.struct((-F.col(col)).alias("neg_points"), F.lit(i).alias("tie_order"), label.alias("label"))
        for i, (col, label) in enumerate(labels)
    ])
    positive = F.filter(F.sort_array(items), lambda x: x["neg_points"] < 0)
    joined = F.array_join(F.transform(positive, lambda x: x["label"]), "; ")
    return F.when(F.size(positive) > 0, joined).otherwise(F.lit(NO_DRIVERS))


def score_columns(df: DataFrame, rules: dict[str, Any]) -> DataFrame:
    """Add the four *_points, lead_score, priority_tier and score_drivers columns.

    Needs seniority_level, job_function, has_valid_website, notes_signal and the company
    attribute columns named in company_rules.attributes (missing attributes score 0).
    """
    out = (
        df.withColumn("title_points", title_points(F.col("seniority_level"), F.col("job_function"), rules).cast("int"))
        .withColumn("company_points", company_points(df, rules).cast("int"))
        .withColumn("website_points", website_points(F.col("has_valid_website"), rules).cast("int"))
        .withColumn("notes_points", notes_points(F.col("notes_signal"), rules).cast("int"))
    )
    out = out.withColumn("lead_score", sum((F.col(c) for c in POINT_COLUMNS[1:]), F.col(POINT_COLUMNS[0])).cast("int"))
    return out.withColumn("priority_tier", priority_tier(F.col("lead_score"), rules)).withColumn(
        "score_drivers", score_drivers(out))
