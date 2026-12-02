"""Dashboard-facing daily sales summary (no buyer data, AC-9; pre-aggregated for AC-12)."""

from pyspark import pipelines as dp

from amazon_sales import schemas, transforms
from amazon_sales.extract import marketplaces
from amazon_sales import pipeline_config as config

cfg = config.load(spark.conf)  # noqa: F821 - `spark` is provided by the pipeline runtime


@dp.materialized_view(
    name=cfg.reporting("daily_sales"),
    comment=schemas.REPORTING_TABLES["daily_sales"][0],
    schema=schemas.ddl(schemas.DAILY_SALES),
    cluster_by=["sales_date", "marketplace_id"],
    table_properties={"delta.enableChangeDataFeed": "true", "pipelines.autoOptimize.managed": "true"},
)
def daily_sales():
    return transforms.daily_sales(
        spark.read.table(cfg.curated("order_items")),  # noqa: F821
        spark.read.table(cfg.curated("refunds")),  # noqa: F821
        spark.read.table(cfg.curated("products")),  # noqa: F821
        marketplaces.currency_by_id(),
        marketplaces.id_by_name(),
    )
