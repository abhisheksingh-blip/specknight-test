# Databricks notebook source
# MAGIC %md
# MAGIC # AC-2: reconcile curated orders with a Seller Central "All Orders" export
# MAGIC
# MAGIC 1. In Seller Central, download *Reports > Fulfillment > All Orders* (by order date) for one closed period
# MAGIC    and one marketplace, and upload the tab-separated file to `/Volumes/<catalog>/raw/landing/reconciliation/`.
# MAGIC 2. Run this notebook with the period, marketplace and file name.
# MAGIC
# MAGIC Distinct order count must match exactly, and `sum(item-price)` must match exactly per currency.
# MAGIC Both sides use the same filter: purchase date in the marketplace time zone (`purchase_date_local`) and
# MAGIC the order statuses selected below (the export includes cancelled orders).

# COMMAND ----------

dbutils.widgets.text("catalog", "amazon_sales")  # noqa: F821
dbutils.widgets.text("raw_schema", "raw")  # noqa: F821
dbutils.widgets.text("curated_schema", "curated")  # noqa: F821
dbutils.widgets.text("period_start", "")  # noqa: F821
dbutils.widgets.text("period_end", "")  # noqa: F821  (inclusive)
dbutils.widgets.text("marketplace_id", "ATVPDKIKX0DER")  # noqa: F821
dbutils.widgets.text("export_file", "")  # noqa: F821
dbutils.widgets.text("exclude_statuses", "")  # noqa: F821  e.g. Cancelled

p = {k: dbutils.widgets.get(k) for k in [  # noqa: F821
    "catalog", "raw_schema", "curated_schema", "period_start", "period_end", "marketplace_id", "export_file",
    "exclude_statuses"]}
assert p["period_start"] and p["period_end"] and p["export_file"], "period_start, period_end and export_file are required"

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

from amazon_sales.extract import marketplaces  # noqa: E402

mp = marketplaces.get(p["marketplace_id"])
excluded = [s.strip() for s in p["exclude_statuses"].split(",") if s.strip()]
path = f"/Volumes/{p['catalog']}/{p['raw_schema']}/landing/reconciliation/{p['export_file']}"

portal = (
    spark.read.option("sep", "\t").option("header", "true").csv(path)  # noqa: F821
    .filter(F.col("sales-channel") == mp.marketplace_name)
    .withColumn("purchase_date_local",
                F.to_date(F.from_utc_timestamp(F.to_timestamp("purchase-date"), mp.time_zone)))
    .filter(F.col("purchase_date_local").between(p["period_start"], p["period_end"]))
    .filter(~F.col("order-status").isin(excluded) if excluded else F.lit(True))
)
portal_summary = portal.groupBy(F.col("currency").alias("currency_code")).agg(
    F.countDistinct("amazon-order-id").alias("orders"),
    F.sum(F.col("item-price").cast("decimal(18,2)")).alias("item_sales"),
)

curated = (
    spark.table(f"{p['catalog']}.{p['curated_schema']}.order_items")  # noqa: F821
    .filter(F.col("marketplace_id") == p["marketplace_id"])
    .filter(F.col("purchase_date_local").between(p["period_start"], p["period_end"]))
    .filter(~F.col("order_status").isin([s.replace("Cancelled", "Canceled") for s in excluded]) if excluded else F.lit(True))
)
curated_summary = curated.groupBy("currency_code").agg(
    F.countDistinct("amazon_order_id").alias("orders"),
    F.sum("item_price").alias("item_sales"),
)

# COMMAND ----------

joined = portal_summary.alias("p").join(curated_summary.alias("c"), "currency_code", "full_outer")
diff = joined.filter(
    ~(F.col("p.orders") <=> F.col("c.orders")) | ~(F.col("p.item_sales") <=> F.col("c.item_sales"))
)
display(joined)  # noqa: F821
mismatches = diff.collect()
assert not mismatches, f"AC-2 reconciliation failed: {mismatches}"
print("AC-2 reconciliation passed")
