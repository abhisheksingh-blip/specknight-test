"""Column definitions and comments for every Amazon table (AC-1 documentation, AC-9 masks).

The pipeline builds its ``schema=`` DDL strings from here, so every column of every
pipeline table carries a comment, and PII columns carry the ``mask_pii`` column mask.
"""

from __future__ import annotations

from dataclasses import dataclass

from amazon_sales.extract.landing import ALLOWLISTS


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    comment: str
    nullable: bool = True
    pii: str | None = None  # tag value for the `pii` column tag; also gets the mask


def ddl(columns: list[Column], mask_function: str | None = None) -> str:
    parts = []
    for c in columns:
        spec = f"{c.name} {c.type.upper()}"
        if not c.nullable:
            spec += " NOT NULL"
        spec += " COMMENT '" + c.comment.replace("'", "\\'") + "'"
        if c.pii and mask_function:
            spec += f" MASK {mask_function}"
        parts.append(spec)
    return ", ".join(parts)


# -- shared descriptions ------------------------------------------------------------

_DESCRIPTIONS = {
    "amazon_order_id": "Amazon order ID (e.g. 113-1234567-1234567)",
    "order_item_id": "Amazon order item ID, unique within an order",
    "purchase_date": "Order purchase time (UTC)",
    "last_update_date": "Time Amazon last updated the order (UTC)",
    "order_status": "Order status, e.g. Pending, Unshipped, Shipped, Canceled",
    "fulfillment_channel": "AFN (fulfilled by Amazon, FBA) or MFN (merchant fulfilled)",
    "sales_channel": "Sales channel, e.g. Amazon.com",
    "marketplace_id": "Amazon marketplace ID, e.g. ATVPDKIKX0DER (US)",
    "is_business_order": "True for Amazon Business orders",
    "ship_city": "Ship-to city",
    "ship_state": "Ship-to state or region",
    "ship_postal_code": "Ship-to postal code (PII quasi-identifier, masked)",
    "ship_country": "Ship-to country code",
    "asin": "Amazon Standard Identification Number",
    "seller_sku": "Seller SKU",
    "title": "Product title on the order item",
    "quantity_ordered": "Units ordered",
    "quantity_shipped": "Units shipped",
    "currency_code": "ISO 4217 currency of the amounts",
    "item_price": "Item price (quantity x unit price), original currency",
    "item_tax": "Tax on the item price",
    "shipping_price": "Shipping price charged",
    "shipping_tax": "Tax on shipping",
    "shipping_discount": "Shipping discount",
    "promotion_discount": "Promotion discount",
    "return_date": "Date the return was received or requested",
    "fnsku": "Fulfillment network SKU",
    "product_name": "Product name from the returns report",
    "quantity": "Quantity",
    "fulfillment_center_id": "FBA fulfillment center that received the return",
    "detailed_disposition": "Condition of the returned unit",
    "reason": "Customer return reason code",
    "status": "Return status",
    "license_plate_number": "FBA license plate number of the returned unit",
    "customer_comments": "Free-text customer comment (PII free text, masked)",
    "order_date": "Order date from the returns report",
    "return_status": "Return request status",
    "amazon_rma_id": "Amazon return merchandise authorization ID",
    "seller_rma_id": "Seller return merchandise authorization ID",
    "item_name": "Product title",
    "return_reason": "Return reason",
    "return_type": "Return type",
    "resolution": "Return resolution (e.g. refund, replacement)",
    "refunded_amount": "Amount refunded to the customer",
    "settlement_id": "Amazon settlement ID",
    "settlement_start_date": "Settlement period start",
    "settlement_end_date": "Settlement period end",
    "deposit_date": "Date the settlement was paid out",
    "total_amount": "Settlement total amount",
    "transaction_type": "Settlement transaction type, e.g. Order, Refund, other-transaction",
    "adjustment_id": "Adjustment ID for refunds and adjustments",
    "shipment_id": "Shipment ID",
    "marketplace_name": "Marketplace name, e.g. Amazon.com",
    "amount_type": "Amount type, e.g. ItemPrice, ItemFees, Promotion",
    "amount_description": "Amount description, e.g. Principal, Tax, FBAPerUnitFulfillmentFee",
    "amount": "Signed amount in the settlement currency (refunds and fees are negative)",
    "fulfillment_id": "Fulfillment channel code from settlement",
    "posted_date": "Date the transaction was posted",
    "posted_date_time": "Time the transaction was posted",
    "order_item_code": "Order item ID (order-item-code)",
    "quantity_purchased": "Units purchased",
    "listing_id": "Listing ID",
    "price": "Listing price",
    "open_date": "Date the listing was created",
    "product_id": "External product ID",
    "product_id_type": "External product ID type",
    "listing_status": "Listing status, e.g. Active, Inactive",
    "brand": "Brand from the Catalog Items API",
    "category": "First classification (browse node) display name",
}

_LINEAGE = [
    Column("_line_number", "bigint", "1-based line number in the source report or extract"),
    Column("_extract_run_id", "string", "Extract that produced the row; joins amazon_sales.raw.extract_runs"),
    Column("_report_id", "string", "SP-API report ID, NULL for API extracts"),
    Column("_report_type", "string", "SP-API report type or API name"),
    Column("_seller_account", "string", "Seller account (secret key prefix) the data came from"),
    Column("_marketplace_id", "string", "Marketplace requested by the extract"),
    Column("_data_start", "string", "Start of the extracted data window (ISO-8601)"),
    Column("_data_end", "string", "End of the extracted data window (ISO-8601)"),
    Column("_original_file", "string", "Volume path of the original file as received"),
]
_INGEST = [
    Column("_rescued_data", "string", "Fields not in the expected schema (source schema drift)"),
    Column("_source_file", "string", "Volume path of the normalized file the row was loaded from"),
    Column("_ingested_at", "timestamp", "Time the row was loaded into bronze"),
]

PII_TAGS = {"ship_postal_code": "quasi_identifier", "customer_comments": "free_text"}

BRONZE_TABLES = {
    "order_lines": "Bronze Amazon order lines from SP-API Orders v0; ship_postal_code tagged pii and masked",
    "returns_fba": "Bronze GET_FBA_FULFILLMENT_CUSTOMER_RETURNS_DATA; customer_comments tagged pii and masked",
    "returns_mfn": "Bronze GET_FLAT_FILE_RETURNS_DATA_BY_RETURN_DATE",
    "settlement": "Bronze GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2",
    "listings": "Bronze GET_MERCHANT_LISTINGS_ALL_DATA",
    "catalog_items": "Bronze SP-API Catalog Items 2022-04-01 summaries and classifications",
}


def bronze_source_columns(dataset: str) -> list[Column]:
    """Columns present in the normalized JSONL files (Auto Loader read schema)."""
    cols = [
        Column(n, "string", f"As received: {_DESCRIPTIONS[n]}", pii=PII_TAGS.get(n))
        for n in ALLOWLISTS[dataset]
    ]
    return cols + _LINEAGE


def bronze_columns(dataset: str) -> list[Column]:
    return bronze_source_columns(dataset) + _INGEST


def _c(name: str, type_: str, nullable: bool = True, comment: str | None = None, pii: str | None = None) -> Column:
    return Column(name, type_, comment or _DESCRIPTIONS[name], nullable, pii)


_CURATED_LINEAGE = [
    Column("_extract_run_id", "string", "Extract that produced the current version; joins raw.extract_runs"),
    Column("_report_id", "string", "SP-API report ID of the current version, NULL for API extracts"),
    Column("_source_file", "string", "Volume path of the normalized file of the current version"),
    Column("_ingested_at", "timestamp", "Time the current version was loaded into bronze"),
    Column("_updated_at", "timestamp", "Time of the refresh that last changed this row"),
]

ORDER_ITEMS = [
    _c("amazon_order_id", "string", False), _c("order_item_id", "string", False),
    _c("marketplace_id", "string", False),
    _c("seller_account", "string", False, "Seller account the order belongs to"),
    _c("sales_channel", "string"), _c("order_status", "string"), _c("fulfillment_channel", "string"),
    _c("purchase_date", "timestamp", False),
    _c("purchase_date_local", "date", False, "Purchase date in the marketplace time zone (matches Seller Central)"),
    _c("last_update_date", "timestamp"), _c("is_business_order", "boolean"),
    _c("asin", "string"), _c("seller_sku", "string"),
    _c("product_title", "string", comment="Product title on the order item"),
    _c("quantity_ordered", "int"), _c("quantity_shipped", "int"), _c("currency_code", "string"),
    _c("item_price", "decimal(18,2)"), _c("item_tax", "decimal(18,2)"), _c("shipping_price", "decimal(18,2)"),
    _c("shipping_tax", "decimal(18,2)"), _c("shipping_discount", "decimal(18,2)"),
    _c("promotion_discount", "decimal(18,2)"),
    _c("ship_city", "string"), _c("ship_state", "string"),
    _c("ship_postal_code", "string", pii="quasi_identifier"), _c("ship_country", "string"),
    *_CURATED_LINEAGE,
]

ORDERS = [
    _c("amazon_order_id", "string", False), _c("marketplace_id", "string", False),
    _c("seller_account", "string", False, "Seller account the order belongs to"),
    _c("sales_channel", "string"), _c("order_status", "string"), _c("fulfillment_channel", "string"),
    _c("purchase_date", "timestamp", False),
    _c("purchase_date_local", "date", False, "Purchase date in the marketplace time zone (matches Seller Central)"),
    _c("last_update_date", "timestamp"), _c("is_business_order", "boolean"), _c("ship_country", "string"),
    _c("currency_code", "string"),
    _c("item_count", "int", comment="Number of order items"),
    _c("units_ordered", "bigint", comment="Total units ordered"),
    _c("item_sales_amount", "decimal(18,2)", comment="Sum of item_price over the order items"),
    _c("item_tax_amount", "decimal(18,2)", comment="Sum of item_tax"),
    _c("shipping_amount", "decimal(18,2)", comment="Sum of shipping_price"),
    _c("promotion_discount_amount", "decimal(18,2)", comment="Sum of promotion_discount"),
    Column("_updated_at", "timestamp", "Latest refresh that changed any item of the order"),
]

PRODUCTS = [
    _c("marketplace_id", "string", False), _c("seller_sku", "string", False), _c("asin", "string"),
    _c("listing_id", "string"), _c("product_title", "string", comment="Product title"),
    _c("brand", "string"), _c("category", "string"), _c("listing_status", "string"),
    _c("price", "decimal(18,2)"), _c("currency_code", "string"), _c("fulfillment_channel", "string"),
    _c("open_date", "timestamp"),
    *_CURATED_LINEAGE,
]

RETURNS = [
    _c("return_id", "string", False, comment="Deterministic return key (sha2 of source, order, SKU, date, LPN/RMA)"),
    _c("return_source", "string", False, comment="FBA or MFN"),
    _c("amazon_order_id", "string", False), _c("seller_sku", "string"), _c("asin", "string"),
    _c("return_date", "timestamp"), _c("quantity", "int"), _c("return_reason", "string"),
    _c("return_status", "string"),
    _c("disposition", "string", comment="FBA detailed disposition or MFN resolution"),
    _c("refunded_amount", "decimal(18,2)"), _c("currency_code", "string"), _c("marketplace_id", "string"),
    *_CURATED_LINEAGE,
]

SETTLEMENT_TRANSACTIONS = [
    _c("settlement_id", "string", False),
    _c("line_number", "bigint", False, comment="Line number in the settlement report"),
    _c("settlement_start_date", "timestamp"), _c("settlement_end_date", "timestamp"),
    _c("deposit_date", "timestamp"), _c("transaction_type", "string"), _c("amazon_order_id", "string"),
    _c("order_item_id", "string", comment="Order item ID (settlement order-item-code)"),
    _c("adjustment_id", "string"), _c("shipment_id", "string"), _c("marketplace_name", "string"),
    _c("amount_type", "string"), _c("amount_description", "string"), _c("amount", "decimal(18,2)"),
    _c("currency_code", "string"), _c("posted_date", "timestamp"), _c("seller_sku", "string"),
    _c("quantity_purchased", "int"),
    *_CURATED_LINEAGE,
]

REFUNDS = [
    _c("amazon_order_id", "string"), _c("order_item_id", "string"), _c("seller_sku", "string"),
    _c("settlement_id", "string", False), _c("adjustment_id", "string"), _c("posted_date", "timestamp"),
    _c("posted_date_local", "date", comment="Posted date in the marketplace time zone"),
    _c("currency_code", "string"),
    _c("refund_principal", "decimal(18,2)", comment="Refunded item principal (negative)"),
    _c("refund_tax", "decimal(18,2)", comment="Refunded tax (negative)"),
    _c("refund_fees", "decimal(18,2)", comment="Amazon fees on the refund (ItemFees)"),
    _c("refund_total", "decimal(18,2)", comment="Sum of all refund amounts"),
    Column("_updated_at", "timestamp", "Latest refresh that changed any line of the refund"),
]

DAILY_SALES = [
    _c("sales_date", "date", False, "Purchase date (orders) or refund posted date, marketplace time zone"),
    _c("marketplace_id", "string", False, "Amazon marketplace ID; UNKNOWN for unmatched refunds"),
    _c("seller_sku", "string"), _c("asin", "string"), _c("product_title", "string", comment="Product title"),
    _c("currency_code", "string", False),
    _c("orders_count", "bigint", comment="Distinct non-cancelled orders"),
    _c("units", "bigint", comment="Units ordered (non-cancelled)"),
    _c("gross_item_sales", "decimal(18,2)", comment="Sum of item_price (non-cancelled)"),
    _c("item_tax", "decimal(18,2)", comment="Sum of item_tax"),
    _c("shipping", "decimal(18,2)", comment="Sum of shipping_price"),
    _c("promotion_discount", "decimal(18,2)", comment="Sum of promotion_discount"),
    _c("refunded_units", "bigint", comment="Refunded order items (refund events) posted that day"),
    _c("refund_amount", "decimal(18,2)", comment="Refunded principal posted that day (negative)"),
    _c("net_item_sales", "decimal(18,2)", comment="gross_item_sales + refund_amount"),
    Column("_updated_at", "timestamp", "Time this summary was refreshed"),
]

QUARANTINE = [
    _c("source_dataset", "string", False, "Bronze dataset the record came from"),
    _c("reject_reason", "string", False, "First quality rule the record failed"),
    _c("business_key", "string", comment="Business key of the record, '|' separated"),
    _c("payload", "string", comment="Bronze row as JSON, PII columns removed"),
    Column("_extract_run_id", "string", "Extract that produced the record"),
    Column("_source_file", "string", "Normalized file the record was loaded from"),
    Column("_ingested_at", "timestamp", "Time the record was loaded into bronze"),
]

LOAD_AUDIT = [
    _c("job_run_id", "string", False, "Job run of amazon-sales-refresh"),
    _c("dataset", "string", False, "Bronze dataset"),
    _c("target_table", "string", comment="Table the loaded count was taken from"),
    _c("extracted_records", "bigint", comment="Records written by the extract tasks"),
    _c("loaded_records", "bigint",
       comment="Records of this run whose business key is in the target with this run as lineage"),
    _c("rejected_records", "bigint", comment="Records of this run in quarantine"),
    _c("rescued_records", "bigint", comment="Records of this run with unexpected fields in bronze _rescued_data"),
    _c("max_source_timestamp", "timestamp", comment="Latest successful extract end for the dataset"),
    _c("max_updated_at", "timestamp", comment="Latest _updated_at in the target table"),
    _c("check_status", "string", comment="PASSED or FAILED"),
    _c("check_message", "string", comment="Why the check failed"),
    _c("checked_at", "timestamp", comment="Time of the check"),
]

CURATED_TABLES = {
    "order_items": ("Amazon order line items, one row per amazon_order_id + order_item_id, latest status", ORDER_ITEMS),
    "orders": ("Amazon orders (header level) derived from curated.order_items", ORDERS),
    "products": ("Amazon products (SKU/ASIN, title, brand, category, listing status, price)", PRODUCTS),
    "returns": ("Amazon customer returns (FBA and MFN), linkable to curated.order_items by amazon_order_id and "
                "seller_sku", RETURNS),
    "settlement_transactions": ("Amazon settlement transactions, one row per settlement_id + line_number",
                                SETTLEMENT_TRANSACTIONS),
    "refunds": ("Amazon refunds from settlement (transaction_type = Refund), linked by amazon_order_id + "
                "order_item_id", REFUNDS),
}
REPORTING_TABLES = {
    "daily_sales": ("Dashboard-facing daily Amazon sales by sales_date, marketplace_id, seller_sku and currency; "
                    "no buyer data", DAILY_SALES),
}

TABLE_PROPERTIES = {
    "delta.enableChangeDataFeed": "true",
    "delta.deletedFileRetentionDuration": "interval 30 days",
    "delta.logRetentionDuration": "interval 90 days",
    "pipelines.autoOptimize.managed": "true",
}

# Datasets and their targets, used by the post-load checks.
DATASET_TARGETS = {
    "order_lines": ("curated", "order_items"),
    "returns_fba": ("curated", "returns"),
    "returns_mfn": ("curated", "returns"),
    "settlement": ("curated", "settlement_transactions"),
    "listings": ("curated", "products"),
    "catalog_items": ("raw", "bronze_catalog_items"),
}
