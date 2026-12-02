"""Catalog Items API: brand, title and category per ASIN."""

from __future__ import annotations

import logging
from typing import Any

from amazon_sales.extract.sp_api_client import SpApiError

logger = logging.getLogger(__name__)

CATALOG_PATH = "/catalog/2022-04-01/items"

# Catalog Items 2022-04-01 fields for includedData=summaries,classifications; anything else is
# schema drift (AC-7).
ITEM_KEYS = frozenset({"asin", "summaries", "classifications"})
SUMMARY_KEYS = frozenset({
    "marketplaceId", "adultProduct", "autographed", "brand", "browseClassification", "color", "itemClassification",
    "itemName", "manufacturer", "memorabilia", "modelNumber", "packageQuantity", "partNumber", "releaseDate",
    "size", "style", "tradeInEligible", "websiteDisplayGroup", "websiteDisplayGroupName",
})
CLASSIFICATION_GROUP_KEYS = frozenset({"marketplaceId", "classifications"})
CLASSIFICATION_KEYS = frozenset({"displayName", "classificationId", "parent"})


def parse_catalog_item(body: dict, asin: str, marketplace_id: str) -> dict:
    summary = next(
        (s for s in body.get("summaries") or [] if s.get("marketplaceId") == marketplace_id),
        None,
    ) or {}
    category = None
    for group in body.get("classifications") or []:
        if group.get("marketplaceId") == marketplace_id and group.get("classifications"):
            category = group["classifications"][0].get("displayName")
            break
    return {
        "asin": body.get("asin") or asin,
        "marketplace_id": marketplace_id,
        "brand": summary.get("brand"),
        "item_name": summary.get("itemName"),
        "category": category,
    }


def catalog_unexpected_fields(raw: list[dict]) -> list[str]:
    """Fields in the raw Catalog Items responses that the extractor does not know."""
    found: set[str] = set()

    def unknown(prefix: str, obj: Any, known: frozenset[str]) -> None:
        if isinstance(obj, dict):
            found.update(f"{prefix}.{k}" for k in obj if k not in known)

    for body in raw:
        unknown("item", body, ITEM_KEYS)
        for summary in body.get("summaries") or []:
            unknown("item.summaries", summary, SUMMARY_KEYS)
        for group in body.get("classifications") or []:
            unknown("item.classifications", group, CLASSIFICATION_GROUP_KEYS)
            for c in group.get("classifications") or []:
                unknown("item.classifications.classifications", c, CLASSIFICATION_KEYS)
    return sorted(found)


def enrich_asins(client: Any, asins: list[str], marketplace_id: str) -> tuple[list[dict], list[dict]]:
    """Returns (records, raw responses). ASINs unknown to the catalog (404) are skipped."""
    records, raw = [], []
    for asin in asins:
        try:
            body = client.request(
                "GET",
                f"{CATALOG_PATH}/{asin}",
                params={"marketplaceIds": marketplace_id, "includedData": "summaries,classifications"},
            )
        except SpApiError as exc:
            if exc.status == 404:
                logger.info("ASIN %s not found in catalog for %s", asin, marketplace_id)
                continue
            raise
        raw.append(body)
        records.append(parse_catalog_item(body, asin, marketplace_id))
    return records, raw
