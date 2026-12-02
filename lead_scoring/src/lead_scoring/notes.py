"""Notes intent signal (AC-6): keyword rules by default, optional ai_query with keyword fallback."""

from __future__ import annotations

import json
import re
from typing import Any

from pyspark.sql import Column
from pyspark.sql import functions as F

from lead_scoring.config import NOTES_SIGNALS

KEYWORD_ORDER = ("Negative", "High", "Medium", "Low")
NO_NOTES = ("Neutral", "No notes provided")
NO_KEYWORDS = ("Neutral", "No intent keywords found")
AI_SCHEMA = "signal STRING, reason STRING"

AI_INSTRUCTION = (
    "You score B2B sales leads. Classify the purchase intent expressed in the sales notes below as "
    "exactly one of: High, Medium, Neutral, Low, Negative. Give a reason of at most 20 words. "
    'Answer only with JSON: {"signal": "<one of the five>", "reason": "<reason>"}. Notes: '
)
AI_RESPONSE_FORMAT = json.dumps({
    "type": "json_schema",
    "json_schema": {
        "name": "notes_signal",
        "schema": {
            "type": "object",
            "properties": {"signal": {"type": "string", "enum": list(NOTES_SIGNALS)}, "reason": {"type": "string"}},
            "required": ["signal", "reason"],
        },
        "strict": True,
    },
})


def keyword_pattern(keywords: list[str]) -> str:
    """Whole-word, case-insensitive alternation; group 1 is the matched keyword."""
    return r"(?i)\b(" + "|".join(re.escape(k) for k in keywords) + r")\b"


def _signal(signal: str, reason: str | Column) -> Column:
    return F.struct(F.lit(signal).alias("signal"), (reason if isinstance(reason, Column) else F.lit(reason)).alias("reason"))


def is_blank(col: Column) -> Column:
    return F.coalesce(F.trim(col) == "", F.lit(True))


def keyword_notes_signal(col: Column, rules: dict[str, Any]) -> Column:
    """struct<signal, reason>; blank -> ('Neutral', 'No notes provided'), no match -> Neutral."""
    keywords = rules["notes"]["keywords"]
    expr = F.when(is_blank(col), _signal(*NO_NOTES))
    for signal in KEYWORD_ORDER:
        if not keywords.get(signal):
            continue
        pattern = keyword_pattern(keywords[signal])
        reason = F.concat(F.lit("Matched '"), F.lower(F.regexp_extract(col, pattern, 1)), F.lit("'"))
        expr = expr.when(col.rlike(pattern), _signal(signal, reason))
    return expr.otherwise(_signal(*NO_KEYWORDS))


def notes_hash(col: Column) -> Column:
    return F.sha2(F.coalesce(col, F.lit("")), 256)


def build_ai_prompt(col: Column) -> Column:
    return F.concat(F.lit(AI_INSTRUCTION), col)


def ai_query_expr(endpoint: str, prompt_column: str) -> str:
    """SQL for one ai_query call; ``failOnError => false`` returns a struct with the error message."""
    if not re.match(r"^[A-Za-z0-9_.-]+$", endpoint):
        raise ValueError(f"invalid serving endpoint name {endpoint!r}")
    fmt = AI_RESPONSE_FORMAT.replace("'", "\\'")
    return (f"ai_query('{endpoint}', {prompt_column}, responseFormat => '{fmt}', failOnError => false)")


def ai_response_text(ai_struct: Column) -> Column:
    """Response text of an ai_query(..., failOnError => false) result (field name differs by release)."""
    as_json = F.to_json(ai_struct)
    return F.coalesce(F.get_json_object(as_json, "$.response"), F.get_json_object(as_json, "$.result"))


def normalise_ai_signal(ai_text: Column, keyword_col: Column) -> Column:
    """struct<signal, reason, method>: the AI answer when it is valid JSON with an allowed signal,
    otherwise the keyword struct with method 'keyword_fallback'."""
    parsed = F.from_json(ai_text, AI_SCHEMA)
    signal = F.initcap(F.trim(parsed["signal"]))
    valid = F.coalesce(signal.isin(list(NOTES_SIGNALS)), F.lit(False))
    reason = F.coalesce(F.substring(F.trim(parsed["reason"]), 1, 200), F.lit("AI classification"))
    return F.when(
        valid,
        F.struct(signal.alias("signal"), reason.alias("reason"), F.lit("ai_query").alias("method")),
    ).otherwise(
        F.struct(keyword_col["signal"].alias("signal"), keyword_col["reason"].alias("reason"),
                 F.lit("keyword_fallback").alias("method"))
    )
