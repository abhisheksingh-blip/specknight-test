"""Quality routing, quarantine and curated SCD1 tables (AUTO CDC on Amazon business keys)."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from amazon_sales import schemas, transforms
from amazon_sales.extract import marketplaces
from amazon_sales import pipeline_config as config

cfg = config.load(spark.conf)  # noqa: F821 - `spark` is provided by the pipeline runtime

TZ_BY_ID = marketplaces.time_zone_by_id()
CURRENCY_BY_ID = marketplaces.currency_by_id()

# dataset -> (business key columns for quarantine, PII columns kept out of the payload)
QUARANTINE_KEYS = {
    "order_lines": (["amazon_order_id", "order_item_id"], ["ship_postal_code"]),
    "returns_fba": (["amazon_order_id", "seller_sku", "return_date"], ["customer_comments"]),
    "returns_mfn": (["amazon_order_id", "seller_sku", "amazon_rma_id"], []),
    "settlement": (["settlement_id", "_line_number"], []),
    "listings": (["_marketplace_id", "seller_sku"], []),
    "catalog_items": (["asin", "marketplace_id"], []),
}


def _bronze_stream(dataset: str):
    # skipChangeCommits: the PII retention task updates old bronze rows in place.
    return spark.readStream.option("skipChangeCommits", "true").table(cfg.raw(f"bronze_{dataset}"))  # noqa: F821


def _define_checked(dataset: str) -> None:
    @dp.temporary_view(name=f"{dataset}_checked")
    def checked():
        return transforms.with_reject_reason(_bronze_stream(dataset), dataset, cfg.allowed_currencies)


def _valid(dataset: str):
    return spark.readStream.table(f"{dataset}_checked").filter(F.col("reject_reason").isNull())  # noqa: F821


for _dataset in schemas.BRONZE_TABLES:
    _define_checked(_dataset)

# -- quarantine (AC-8) ----------------------------------------------------------------

dp.create_streaming_table(
    name=cfg.raw("quarantine"),
    comment="Rejected Amazon records (missing order ID, missing purchase date, unparseable amount, "
    "unknown currency, ...)",
    schema=schemas.ddl(schemas.QUARANTINE),
)


def _define_quarantine_flow(dataset: str) -> None:
    keys, pii = QUARANTINE_KEYS[dataset]

    @dp.append_flow(target=cfg.raw("quarantine"), name=f"quarantine_{dataset}")
    def quarantine():
        checked = spark.readStream.table(f"{dataset}_checked")  # noqa: F821
        return transforms.quarantine_rows(checked, dataset, keys, pii)


for _dataset in schemas.BRONZE_TABLES:
    _define_quarantine_flow(_dataset)

# -- curated SCD1 targets (AC-3, AC-4) ----------------------------------------------------


def _curated_table(name: str, cluster_by: list[str] | None = None) -> None:
    comment, columns = schemas.CURATED_TABLES[name]
    dp.create_streaming_table(
        name=cfg.curated(name),
        comment=comment,
        schema=schemas.ddl(columns, cfg.mask_function),
        cluster_by=cluster_by,
        table_properties=schemas.TABLE_PROPERTIES,
    )


@dp.temporary_view(name="order_items_source")
def order_items_source():
    return transforms.project_order_items(_valid("order_lines"), TZ_BY_ID)


_curated_table("order_items", cluster_by=["purchase_date_local", "marketplace_id"])
dp.create_auto_cdc_flow(
    target=cfg.curated("order_items"),
    source="order_items_source",
    keys=["amazon_order_id", "order_item_id"],
    sequence_by=F.struct("last_update_date", "_ingested_at"),
    stored_as_scd_type=1,
)


@dp.temporary_view(name="products_source")
def products_source():
    catalog = spark.read.table(cfg.raw("bronze_catalog_items")).filter("asin IS NOT NULL")  # noqa: F821
    return transforms.project_products(_valid("listings"), transforms.latest_catalog(catalog), CURRENCY_BY_ID)


_curated_table("products")
dp.create_auto_cdc_flow(
    target=cfg.curated("products"),
    source="products_source",
    keys=["marketplace_id", "seller_sku"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
)


@dp.temporary_view(name="returns_fba_source")
def returns_fba_source():
    return transforms.project_returns_fba(_valid("returns_fba"))


@dp.temporary_view(name="returns_mfn_source")
def returns_mfn_source():
    return transforms.project_returns_mfn(_valid("returns_mfn"))


_curated_table("returns")
for _source in ("returns_fba_source", "returns_mfn_source"):
    dp.create_auto_cdc_flow(
        target=cfg.curated("returns"),
        source=_source,
        keys=["return_id"],
        sequence_by="_ingested_at",
        stored_as_scd_type=1,
        name=f"returns_from_{_source}",
    )


@dp.temporary_view(name="settlement_source")
def settlement_source():
    return transforms.project_settlement(_valid("settlement"))


_curated_table("settlement_transactions")
dp.create_auto_cdc_flow(
    target=cfg.curated("settlement_transactions"),
    source="settlement_source",
    keys=["settlement_id", "line_number"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
)

# -- derived materialized views (AC-5) ----------------------------------------------------


@dp.materialized_view(
    name=cfg.curated("orders"),
    comment=schemas.CURATED_TABLES["orders"][0],
    schema=schemas.ddl(schemas.ORDERS),
)
def orders():
    return transforms.orders_from_items(spark.read.table(cfg.curated("order_items")))  # noqa: F821


@dp.materialized_view(
    name=cfg.curated("refunds"),
    comment=schemas.CURATED_TABLES["refunds"][0],
    schema=schemas.ddl(schemas.REFUNDS),
)
def refunds():
    settlement = spark.read.table(cfg.curated("settlement_transactions"))  # noqa: F821
    return transforms.refunds_from_settlement(settlement, marketplaces.time_zone_by_name())
