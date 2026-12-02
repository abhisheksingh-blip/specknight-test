"""Bronze streaming tables: Auto Loader over the promoted normalized JSONL files.

Every value is read as a string with an explicit schema, so unexpected source fields land
in ``_rescued_data`` (counted as schema drift by the quality_checks task).
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from amazon_sales import schemas
from amazon_sales import pipeline_config as config

cfg = config.load(spark.conf)  # noqa: F821 - `spark` is provided by the pipeline runtime


def _read_schema(dataset: str) -> str:
    return ", ".join(f"{c.name} {c.type.upper()}" for c in schemas.bronze_source_columns(dataset))


def _define_bronze(dataset: str) -> None:
    @dp.table(
        name=cfg.raw(f"bronze_{dataset}"),
        comment=schemas.BRONZE_TABLES[dataset],
        schema=schemas.ddl(schemas.bronze_columns(dataset), cfg.mask_function),
        table_properties={"delta.enableChangeDataFeed": "true", "pipelines.autoOptimize.managed": "true"},
    )
    def bronze():
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "false")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("rescuedDataColumn", "_rescued_data")
            # run_id=<id> folders are lineage, not partition columns.
            .option("cloudFiles.partitionColumns", "")
            .schema(_read_schema(dataset))
            .load(f"{cfg.landing_root}/normalized/{dataset}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )


for _dataset in schemas.BRONZE_TABLES:
    _define_bronze(_dataset)
