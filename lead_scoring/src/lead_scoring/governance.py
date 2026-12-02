"""PII column tags on pipeline-managed tables (AC-12).

Bronze header names come from config/source_column_map.yml, which SQL file tasks cannot read,
so the tags are applied from Python by the build_gold task, after the pipeline created the tables.
"""

from __future__ import annotations

import re
from typing import Any

from lead_scoring.config import pii_headers

SILVER_PII_COLUMNS = ("full_name", "email", "phone")
_NAME = re.compile(r"^[A-Za-z0-9_-]+$")


def pii_tag_statements(catalog: str, schema: str, column_map: dict[str, dict[str, Any]],
                       bronze_columns: list[str]) -> list[str]:
    for name in (catalog, schema):
        if not _NAME.match(name):
            raise ValueError(f"invalid catalog or schema name {name!r}")
    prefix = f"`{catalog}`.`{schema}`"
    bronze = [h for h in pii_headers(column_map) if h in bronze_columns]
    silver = [c for c in SILVER_PII_COLUMNS if column_map[c]["pii"]]
    stmts = [f"SET TAG ON COLUMN {prefix}.{t}.`{c}` `pii` = `true`"
             for t in ("bronze_leads_raw", "silver_leads_rejected") for c in bronze]
    stmts += [f"SET TAG ON COLUMN {prefix}.silver_leads.`{c}` `pii` = `true`" for c in silver]
    stmts += [f"SET TAG ON TABLE {prefix}.{t} `source` = `datablist_ai_lead_scoring`"
              for t in ("bronze_leads_raw", "silver_leads", "silver_leads_rejected")]
    return stmts
