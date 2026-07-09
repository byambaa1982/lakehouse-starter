"""Bronze layer: land raw files exactly as they arrive, plus lineage columns.

Auto Loader (cloudFiles) ingests incrementally — each pipeline update picks up
only files it hasn't seen. No parsing opinions here; that's silver's job.
"""

import dlt
from pyspark.sql import functions as F

RAW = spark.conf.get("raw_data_path")  # noqa: F821 - `spark` is provided by the DLT runtime


@dlt.table(
    name="bronze_orders",
    comment="Raw order events from the landing volume, ingested with Auto Loader.",
    table_properties={"quality": "bronze"},
)
def bronze_orders():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{RAW}/orders")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dlt.table(
    name="bronze_customers_cdc",
    comment="Customer change-data-capture events (INSERT/UPDATE/DELETE) as they arrive.",
    table_properties={"quality": "bronze"},
)
def bronze_customers_cdc():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{RAW}/customers_cdc")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
