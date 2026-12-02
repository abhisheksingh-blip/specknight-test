"""Unity Catalog tags for pipeline-managed tables (the pipeline DDL cannot carry tags).

Runs at the start of ``quality_checks``, after the pipeline update, so every table exists.
"""

from __future__ import annotations

import logging
from typing import Any

from amazon_sales import schemas

logger = logging.getLogger("amazon_sales.quality")

SOURCE_TAG = ("source", "amazon_sp_api")


def tag_statements(catalog: str, raw: str, curated: str, reporting: str) -> list[str]:
    tables = [f"{catalog}.{raw}.bronze_{d}" for d in schemas.BRONZE_TABLES]
    tables += [f"{catalog}.{raw}.quarantine"]
    tables += [f"{catalog}.{curated}.{t}" for t in schemas.CURATED_TABLES]
    tables += [f"{catalog}.{reporting}.{t}" for t in schemas.REPORTING_TABLES]
    key, value = SOURCE_TAG
    stmts = [f"SET TAG ON TABLE {t} `{key}` = `{value}`" for t in tables]

    pii_columns = [
        (f"{catalog}.{raw}.bronze_{d}", c) for d in schemas.BRONZE_TABLES for c in schemas.bronze_columns(d) if c.pii
    ] + [(f"{catalog}.{curated}.order_items", c) for c in schemas.ORDER_ITEMS if c.pii]
    stmts += [f"SET TAG ON COLUMN {t}.{c.name} `pii` = `{c.pii}`" for t, c in pii_columns]
    return stmts


def apply_tags(spark: Any, catalog: str, raw: str, curated: str, reporting: str) -> None:
    for stmt in tag_statements(catalog, raw, curated, reporting):
        spark.sql(stmt)
    logger.info("Applied source and pii tags")
