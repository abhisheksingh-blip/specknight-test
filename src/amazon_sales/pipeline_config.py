"""Pipeline configuration (keys set in resources/amazon_sales.pipeline.yml)."""

from __future__ import annotations

from dataclasses import dataclass

from amazon_sales.extract import marketplaces


@dataclass(frozen=True)
class PipelineConfig:
    catalog: str
    raw_schema: str
    curated_schema: str
    reporting_schema: str
    landing_root: str
    allowed_currencies: list[str]

    def raw(self, name: str) -> str:
        return f"{self.catalog}.{self.raw_schema}.{name}"

    def curated(self, name: str) -> str:
        return f"{self.catalog}.{self.curated_schema}.{name}"

    def reporting(self, name: str) -> str:
        return f"{self.catalog}.{self.reporting_schema}.{name}"

    @property
    def mask_function(self) -> str:
        return self.raw("mask_pii")


def load(conf) -> PipelineConfig:
    """``conf`` is ``spark.conf``. Allowed currencies default to those of ``amazon.marketplace_ids``."""
    catalog = conf.get("amazon.catalog")
    raw_schema = conf.get("amazon.raw_schema")
    explicit = marketplaces.parse_ids(conf.get("amazon.allowed_currencies", ""))
    allowed = explicit or marketplaces.allowed_currencies(marketplaces.parse_ids(conf.get("amazon.marketplace_ids", "")))
    return PipelineConfig(
        catalog=catalog,
        raw_schema=raw_schema,
        curated_schema=conf.get("amazon.curated_schema"),
        reporting_schema=conf.get("amazon.reporting_schema"),
        landing_root=conf.get("amazon.landing_root", f"/Volumes/{catalog}/{raw_schema}/landing"),
        allowed_currencies=allowed,
    )
