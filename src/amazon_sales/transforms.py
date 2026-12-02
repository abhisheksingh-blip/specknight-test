"""Pure DataFrame transformations shared by the Lakeflow pipeline and the unit tests.

No ``pipelines`` import here: the pipeline files only wire these functions into datasets.
Bronze columns are strings; these functions cast them to the curated contract types.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from amazon_sales import schemas
from amazon_sales.quality.rules import decimal_expr, reject_reason_expr, ts_expr


def _case_map(column: str, mapping: dict[str, str], default: str | None = None) -> F.Column:
    whens = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in sorted(mapping.items()))
    other = f"'{default}'" if default is not None else "CAST(NULL AS STRING)"
    return F.expr(f"CASE {column} {whens} ELSE {other} END")


def _ts(column: str) -> F.Column:
    return F.expr(ts_expr(column))


def _dec(column: str) -> F.Column:
    return F.expr(decimal_expr(column))


def _int(column: str) -> F.Column:
    return F.expr(f"try_cast(nullif(trim({column}), '') AS INT)")


def _local_date(ts: F.Column, tz: F.Column) -> F.Column:
    # Requires spark.sql.session.timeZone=UTC (set in the pipeline configuration).
    return F.to_date(F.from_utc_timestamp(ts, tz))


def _select(df: DataFrame, columns: list[schemas.Column]) -> DataFrame:
    return df.select(*[F.col(c.name).cast(c.type) for c in columns])


def _curated_lineage(df: DataFrame) -> DataFrame:
    return df.withColumn("_updated_at", F.current_timestamp())


def with_reject_reason(df: DataFrame, dataset: str, allowed_currencies: list[str]) -> DataFrame:
    return df.withColumn("reject_reason", F.expr(reject_reason_expr(dataset, allowed_currencies)))


def project_order_items(df: DataFrame, tz_by_marketplace: dict[str, str]) -> DataFrame:
    out = (
        df.withColumn("marketplace_id", F.coalesce(F.col("marketplace_id"), F.col("_marketplace_id")))
        .withColumn("seller_account", F.col("_seller_account"))
        .withColumn("purchase_date", _ts("purchase_date"))
        .withColumn("last_update_date", _ts("last_update_date"))
        .withColumn(
            "purchase_date_local",
            _local_date(F.col("purchase_date"), _case_map("marketplace_id", tz_by_marketplace, "UTC")),
        )
        .withColumn("is_business_order", F.lower(F.trim("is_business_order")) == F.lit("true"))
        .withColumn("product_title", F.col("title"))
        .withColumn("quantity_ordered", _int("quantity_ordered"))
        .withColumn("quantity_shipped", _int("quantity_shipped"))
    )
    for money in ("item_price", "item_tax", "shipping_price", "shipping_tax", "shipping_discount",
                  "promotion_discount"):
        out = out.withColumn(money, _dec(money))
    return _select(_curated_lineage(out), schemas.ORDER_ITEMS)


def latest_catalog(catalog_df: DataFrame) -> DataFrame:
    """Latest Catalog Items lookup per (asin, marketplace_id)."""
    w = Window.partitionBy("asin", "marketplace_id").orderBy(F.col("_ingested_at").desc())
    return (
        catalog_df.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select("asin", "marketplace_id", "brand", "category", F.col("item_name").alias("catalog_item_name"))
    )


def project_products(listings_df: DataFrame, catalog_latest: DataFrame, currency_by_marketplace: dict[str, str]):
    listings = (
        listings_df.withColumn("marketplace_id", F.col("_marketplace_id"))
        .withColumn("price", _dec("price"))
        .withColumn("open_date", _ts("open_date"))
        .withColumn("currency_code", _case_map("marketplace_id", currency_by_marketplace))
    )
    joined = listings.join(catalog_latest, ["asin", "marketplace_id"], "left").withColumn(
        "product_title", F.coalesce(F.col("item_name"), F.col("catalog_item_name"))
    )
    return _select(_curated_lineage(joined), schemas.PRODUCTS)


def _return_id(source: str, key_col: str) -> F.Column:
    return F.sha2(
        F.concat_ws(
            "|",
            F.lit(source),
            F.coalesce(F.col("amazon_order_id"), F.lit("")),
            F.coalesce(F.col("seller_sku"), F.lit("")),
            F.coalesce(F.col("_raw_return_date"), F.lit("")),
            F.coalesce(F.col(key_col), F.lit("")),
        ),
        256,
    )


def project_returns_fba(df: DataFrame) -> DataFrame:
    """FBA returns; customer_comments is deliberately not carried into curated (AC-9)."""
    out = (
        df.withColumn("_raw_return_date", F.col("return_date"))
        .withColumn("return_id", _return_id("FBA", "license_plate_number"))
        .withColumn("return_source", F.lit("FBA"))
        .withColumn("return_date", _ts("return_date"))
        .withColumn("quantity", _int("quantity"))
        .withColumn("return_reason", F.col("reason"))
        .withColumn("return_status", F.col("status"))
        .withColumn("disposition", F.col("detailed_disposition"))
        .withColumn("refunded_amount", F.lit(None).cast("decimal(18,2)"))
        .withColumn("currency_code", F.lit(None).cast("string"))
        .withColumn("marketplace_id", F.col("_marketplace_id"))
    )
    return _select(_curated_lineage(out), schemas.RETURNS)


def project_returns_mfn(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("_raw_return_date", F.col("return_date"))
        .withColumn("return_id", _return_id("MFN", "amazon_rma_id"))
        .withColumn("return_source", F.lit("MFN"))
        .withColumn("return_date", _ts("return_date"))
        .withColumn("quantity", _int("quantity"))
        .withColumn("disposition", F.col("resolution"))
        .withColumn("refunded_amount", _dec("refunded_amount"))
        .withColumn("marketplace_id", F.col("_marketplace_id"))
    )
    return _select(_curated_lineage(out), schemas.RETURNS)


def project_settlement(df: DataFrame) -> DataFrame:
    out = (
        df.withColumn("line_number", F.col("_line_number"))
        .withColumn("settlement_start_date", _ts("settlement_start_date"))
        .withColumn("settlement_end_date", _ts("settlement_end_date"))
        .withColumn("deposit_date", _ts("deposit_date"))
        .withColumn("order_item_id", F.col("order_item_code"))
        .withColumn("amount", _dec("amount"))
        .withColumn("posted_date", F.coalesce(_ts("posted_date_time"), _ts("posted_date")))
        .withColumn("quantity_purchased", _int("quantity_purchased"))
    )
    return _select(_curated_lineage(out), schemas.SETTLEMENT_TRANSACTIONS)


def quarantine_rows(df: DataFrame, dataset: str, key_cols: list[str], pii_cols: list[str]) -> DataFrame:
    """Rejected rows with the reason, business key and a PII-free JSON payload."""
    payload_cols = [c for c in df.columns if c not in set(pii_cols) | {"reject_reason"}]
    return df.filter(F.col("reject_reason").isNotNull()).select(
        F.lit(dataset).alias("source_dataset"),
        F.col("reject_reason"),
        F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in key_cols]).alias("business_key"),
        F.to_json(F.struct(*payload_cols)).alias("payload"),
        F.col("_extract_run_id"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )


def latest_by_key(df: DataFrame, keys: list[str], sequence: list[str]) -> DataFrame:
    """Batch equivalent of AUTO CDC SCD1: keep the latest row per key (used by tests)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in sequence])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def orders_from_items(items: DataFrame) -> DataFrame:
    latest = F.struct("last_update_date", "_ingested_at")

    def header(c: str) -> F.Column:
        return F.max_by(c, latest).alias(c)

    out = items.groupBy("amazon_order_id").agg(
        header("marketplace_id"), header("seller_account"), header("sales_channel"), header("order_status"),
        header("fulfillment_channel"), header("purchase_date"), header("purchase_date_local"),
        F.max("last_update_date").alias("last_update_date"), header("is_business_order"),
        header("ship_country"), header("currency_code"),
        F.count(F.lit(1)).alias("item_count"),
        F.sum("quantity_ordered").alias("units_ordered"),
        F.sum("item_price").alias("item_sales_amount"),
        F.sum("item_tax").alias("item_tax_amount"),
        F.sum("shipping_price").alias("shipping_amount"),
        F.sum("promotion_discount").alias("promotion_discount_amount"),
        F.max("_updated_at").alias("_updated_at"),
    )
    return _select(out, schemas.ORDERS)


def refunds_from_settlement(settlement: DataFrame, tz_by_name: dict[str, str]) -> DataFrame:
    refunds = settlement.filter(F.col("transaction_type") == "Refund")

    def amount_where(cond: str) -> F.Column:
        return F.sum(F.when(F.expr(cond), F.col("amount")))

    out = refunds.groupBy("settlement_id", "amazon_order_id", "order_item_id", "adjustment_id").agg(
        F.max("seller_sku").alias("seller_sku"),
        F.min("posted_date").alias("posted_date"),
        F.max("marketplace_name").alias("marketplace_name"),
        F.max("currency_code").alias("currency_code"),
        amount_where("amount_type = 'ItemPrice' AND amount_description = 'Principal'").alias("refund_principal"),
        amount_where("amount_type = 'ItemPrice' AND amount_description LIKE '%Tax'").alias("refund_tax"),
        amount_where("amount_type = 'ItemFees'").alias("refund_fees"),
        F.sum("amount").alias("refund_total"),
        F.max("_updated_at").alias("_updated_at"),
    )
    out = out.withColumn(
        "posted_date_local", _local_date(F.col("posted_date"), _case_map("marketplace_name", tz_by_name, "UTC"))
    )
    return _select(out, schemas.REFUNDS)


def daily_sales(
    order_items: DataFrame,
    refunds: DataFrame,
    products: DataFrame,
    currency_by_marketplace: dict[str, str],
    marketplace_id_by_name: dict[str, str],
) -> DataFrame:
    """Daily gross sales, refunds and net sales by marketplace, SKU and currency."""
    keys = ["sales_date", "marketplace_id", "seller_sku", "currency_code"]
    orders_side = (
        order_items.filter(F.coalesce(F.col("order_status"), F.lit("")) != "Canceled")
        .withColumn("sales_date", F.col("purchase_date_local"))
        .withColumn(
            "currency_code",
            F.coalesce(F.col("currency_code"), _case_map("marketplace_id", currency_by_marketplace)),
        )
        .groupBy(*keys)
        .agg(
            F.countDistinct("amazon_order_id").alias("orders_count"),
            F.sum("quantity_ordered").cast("bigint").alias("units"),
            F.sum("item_price").alias("gross_item_sales"),
            F.sum("item_tax").alias("item_tax"),
            F.sum("shipping_price").alias("shipping"),
            F.sum("promotion_discount").alias("promotion_discount"),
        )
    )
    item_keys = order_items.select(
        "amazon_order_id", "order_item_id",
        F.col("marketplace_id").alias("_item_marketplace_id"), F.col("seller_sku").alias("_item_sku"),
    )
    refunds_side = (
        refunds.join(item_keys, ["amazon_order_id", "order_item_id"], "left")
        .withColumn("sales_date", F.col("posted_date_local"))
        .withColumn(
            "marketplace_id",
            F.coalesce(F.col("_item_marketplace_id"), _case_map("marketplace_name", marketplace_id_by_name), F.lit("UNKNOWN"))
            if "marketplace_name" in refunds.columns
            else F.coalesce(F.col("_item_marketplace_id"), F.lit("UNKNOWN")),
        )
        .withColumn("seller_sku", F.coalesce(F.col("seller_sku"), F.col("_item_sku")))
        .groupBy(*keys)
        .agg(
            F.count(F.lit(1)).alias("refunded_units"),
            F.sum("refund_principal").alias("refund_amount"),
        )
    )
    combined = orders_side.unionByName(refunds_side, allowMissingColumns=True)
    summed = combined.filter(F.col("sales_date").isNotNull() & F.col("currency_code").isNotNull()).groupBy(
        *keys
    ).agg(
        *[F.sum(c).alias(c) for c in ("orders_count", "units", "gross_item_sales", "item_tax", "shipping",
                                      "promotion_discount", "refunded_units", "refund_amount")]
    )
    product_attrs = products.select(
        "marketplace_id", "seller_sku", "asin", "product_title"
    ).dropDuplicates(["marketplace_id", "seller_sku"])
    out = (
        summed.join(product_attrs, ["marketplace_id", "seller_sku"], "left")
        .withColumn(
            "net_item_sales",
            F.coalesce(F.col("gross_item_sales"), F.lit(0)) + F.coalesce(F.col("refund_amount"), F.lit(0)),
        )
        .withColumn("_updated_at", F.current_timestamp())
    )
    return _select(out, schemas.DAILY_SALES)
