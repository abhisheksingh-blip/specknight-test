"""Orders API extraction: extraction windows and denormalized order lines (one per item)."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from amazon_sales.extract.landing import allowlist_fields

logger = logging.getLogger(__name__)

BACKFILL_CHUNK_DAYS = 30
SAFETY_LAG = timedelta(minutes=5)

# Orders API path -> bronze column. Buyer data is never mapped (and is not returned
# without a Restricted Data Token anyway).
ORDER_HEADER_FIELDS = {
    "AmazonOrderId": "amazon_order_id",
    "PurchaseDate": "purchase_date",
    "LastUpdateDate": "last_update_date",
    "OrderStatus": "order_status",
    "FulfillmentChannel": "fulfillment_channel",
    "SalesChannel": "sales_channel",
    "MarketplaceId": "marketplace_id",
    "IsBusinessOrder": "is_business_order",
    "ShippingAddress.City": "ship_city",
    "ShippingAddress.StateOrRegion": "ship_state",
    "ShippingAddress.PostalCode": "ship_postal_code",
    "ShippingAddress.CountryCode": "ship_country",
}
ORDER_ITEM_FIELDS = {
    "OrderItemId": "order_item_id",
    "ASIN": "asin",
    "SellerSKU": "seller_sku",
    "Title": "title",
    "QuantityOrdered": "quantity_ordered",
    "QuantityShipped": "quantity_shipped",
}
ORDER_MONEY_FIELDS = {
    "ItemPrice": "item_price",
    "ItemTax": "item_tax",
    "ShippingPrice": "shipping_price",
    "ShippingTax": "shipping_tax",
    "ShippingDiscount": "shipping_discount",
    "PromotionDiscount": "promotion_discount",
}

# Orders v0 fields we know about and deliberately drop. Anything else in a response is
# schema drift (AC-7), e.g. a renamed amount field that would otherwise load as NULL.
ORDER_IGNORED_KEYS = frozenset({
    "SellerOrderId", "OrderChannel", "ShipServiceLevel", "OrderTotal", "NumberOfItemsShipped",
    "NumberOfItemsUnshipped", "PaymentExecutionDetail", "PaymentMethod", "PaymentMethodDetails",
    "ShipmentServiceLevelCategory", "EasyShipShipmentStatus", "CbaDisplayableShippingLabel", "OrderType",
    "EarliestShipDate", "LatestShipDate", "EarliestDeliveryDate", "LatestDeliveryDate", "IsPrime",
    "IsPremiumOrder", "IsGlobalExpressEnabled", "ReplacedOrderId", "IsReplacementOrder",
    "PromiseResponseDueDate", "IsEstimatedShipDateSet", "IsSoldByAB", "IsIBA", "DefaultShipFromLocationAddress",
    "BuyerInvoicePreference", "BuyerTaxInformation", "FulfillmentInstruction", "IsISPU", "IsAccessPointOrder",
    "MarketplaceTaxInfo", "SellerDisplayName", "BuyerInfo", "AutomatedShippingSettings", "HasRegulatedItems",
    "ElectronicInvoiceStatus",
})
SHIPPING_ADDRESS_KEYS = frozenset({
    "Name", "CompanyName", "AddressLine1", "AddressLine2", "AddressLine3", "City", "County", "District",
    "StateOrRegion", "Municipality", "PostalCode", "CountryCode", "Phone", "AddressType", "ExtendedFields",
})
ITEM_IGNORED_KEYS = frozenset({
    "AssociatedItems", "ProductInfo", "PointsGranted", "ShippingDiscountTax", "PromotionDiscountTax",
    "PromotionIds", "CODFee", "CODFeeDiscount", "IsGift", "ConditionNote", "ConditionId", "ConditionSubtypeId",
    "ScheduledDeliveryStartDate", "ScheduledDeliveryEndDate", "PriceDesignation", "TaxCollection",
    "SerialNumberRequired", "IsTransparency", "IossNumber", "StoreChainStoreId", "DeemedResellerCategory",
    "BuyerInfo", "BuyerRequestedCancel", "SerialNumbers", "SubstitutionPreferences", "Measurement",
    "ShippingConstraints", "AmazonPrograms",
})
MONEY_KEYS = frozenset({"CurrencyCode", "Amount"})


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime
    mode: str  # "LastUpdated" (incremental) or "Created" (backfill / manual re-extract)


@dataclass
class OrderExtract:
    records: list[dict] = field(default_factory=list)
    raw_pages: list[dict] = field(default_factory=list)


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _chunks(start: datetime, end: datetime, mode: str) -> list[Window]:
    windows = []
    while start < end:
        chunk_end = min(start + timedelta(days=BACKFILL_CHUNK_DAYS), end)
        windows.append(Window(start, chunk_end, mode))
        start = chunk_end
    return windows


def compute_window(
    watermark: datetime | None,
    overlap_hours: int,
    now: datetime,
    backfill_start_date: datetime,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
) -> list[Window]:
    """Windows to extract this run.

    * manual ``window_start``/``window_end``: that purchase period, in 30-day chunks;
    * no watermark yet: backfill from ``backfill_start_date`` in 30-day ``Created`` chunks;
    * otherwise one ``LastUpdated`` window from ``watermark - overlap`` to ``now - 5 min``.
    """
    end = now - SAFETY_LAG
    if window_start or window_end:
        return _chunks(window_start or backfill_start_date, min(window_end or end, end), "Created")
    if watermark is None:
        return _chunks(backfill_start_date, end, "Created")
    start = watermark - timedelta(hours=overlap_hours)
    return [Window(start, end, "LastUpdated")] if start < end else []


def _get(obj: dict, path: str) -> Any:
    for part in path.split("."):
        if not isinstance(obj, dict):
            return None
        obj = obj.get(part)
    return obj


def denormalize(order: dict, item: dict) -> dict:
    """One flat, allowlisted record for an order item, carrying the order header fields."""
    rec: dict[str, Any] = {col: _get(order, path) for path, col in ORDER_HEADER_FIELDS.items()}
    rec.update({col: _get(item, path) for path, col in ORDER_ITEM_FIELDS.items()})
    currencies = set()
    for path, col in ORDER_MONEY_FIELDS.items():
        money = item.get(path) or {}
        rec[col] = money.get("Amount")
        if money.get("CurrencyCode"):
            currencies.add(money["CurrencyCode"])
    # A line mixing currencies is rejected by the unknown_currency rule.
    rec["currency_code"] = currencies.pop() if len(currencies) == 1 else ("MIXED" if currencies else None)
    return allowlist_fields("order_lines", rec)


def _unknown(prefix: str, obj: Any, known: set[str] | frozenset[str]) -> set[str]:
    return {f"{prefix}.{k}" for k in obj if k not in known} if isinstance(obj, dict) else set()


def order_unexpected_fields(raw_pages: list[dict]) -> list[str]:
    """Order and order item fields in the raw responses that the extractor does not know."""
    order_keys = {path.split(".")[0] for path in ORDER_HEADER_FIELDS} | ORDER_IGNORED_KEYS
    item_keys = set(ORDER_ITEM_FIELDS) | set(ORDER_MONEY_FIELDS) | ITEM_IGNORED_KEYS
    found: set[str] = set()
    for page in raw_pages:
        payload = (page.get("response") or {}).get("payload") or {}
        for order in payload.get("Orders") or []:
            found |= _unknown("Order", order, order_keys)
            found |= _unknown("Order.ShippingAddress", order.get("ShippingAddress"), SHIPPING_ADDRESS_KEYS)
        for item in payload.get("OrderItems") or []:
            found |= _unknown("OrderItem", item, item_keys)
            for money in ORDER_MONEY_FIELDS:
                found |= _unknown(f"OrderItem.{money}", item.get(money), MONEY_KEYS)
    return sorted(found)


def _paged(client: Any, path: str, params: dict, list_key: str, raw_pages: list[dict]) -> list[dict]:
    items: list[dict] = []
    next_token = None
    while True:
        query = dict(params)
        if next_token:
            query = {k: v for k, v in params.items() if k == "MarketplaceIds"}
            query["NextToken"] = next_token
        body = client.request("GET", path, params=query)
        raw_pages.append({"path": path, "params": query, "response": body})
        payload = body.get("payload") or {}
        items.extend(payload.get(list_key) or [])
        next_token = payload.get("NextToken")
        if not next_token:
            return items


def extract_order_lines(client: Any, marketplace_ids: list[str], window: Window) -> OrderExtract:
    result = OrderExtract()
    params = {"MarketplaceIds": ",".join(marketplace_ids)}
    if window.mode == "LastUpdated":
        params.update(LastUpdatedAfter=iso(window.start), LastUpdatedBefore=iso(window.end))
    else:
        params.update(CreatedAfter=iso(window.start), CreatedBefore=iso(window.end))
    orders = _paged(client, "/orders/v0/orders", params, "Orders", result.raw_pages)
    for order in orders:
        order_id = order.get("AmazonOrderId")
        if not order_id:
            # Keep it: the missing_order_id rule quarantines it with a reason.
            result.records.append(denormalize(order, {}))
            continue
        items = _paged(client, f"/orders/v0/orders/{order_id}/orderItems", {}, "OrderItems", result.raw_pages)
        for item in items:
            result.records.append(denormalize(order, item))
    logger.info(
        "Extracted %d order lines from %d orders (%s %s..%s)",
        len(result.records), len(orders), window.mode, iso(window.start), iso(window.end),
    )
    return result
