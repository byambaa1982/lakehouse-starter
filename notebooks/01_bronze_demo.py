# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze — inspect the bronze tables the pipeline built
# MAGIC
# MAGIC Bronze (`src/dlt_pipelines/01_bronze.py`) lands raw files exactly as they
# MAGIC arrive and stamps two lineage columns, `_ingested_at` and `_source_file`.
# MAGIC This notebook reads those **real Delta tables** in Unity Catalog and shows
# MAGIC what Auto Loader actually did: which files it consumed, when, and how the
# MAGIC raw payload looks before silver applies any opinions.
# MAGIC
# MAGIC Prerequisite: the pipeline has run at least once
# MAGIC (`databricks bundle run lakehouse_job -t dev`, or notebook `00_setup`).

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "")  # noqa: F821 - blank = find the schema automatically

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821


def resolve_schema(catalog: str, requested: str) -> str:
    """Return the schema holding the medallion tables.

    A fixed default is wrong more often than it is right: `dev` deployments are
    prefixed (`dev_<user>_lakehouse_starter`) and `prod` uses its own name. When
    the widget is blank, look the schema up by the tables it contains instead of
    guessing — a wrong guess fails later with an unhelpful TABLE_OR_VIEW_NOT_FOUND.
    """
    if requested:
        return requested
    candidates = spark.sql(  # noqa: F821 - `spark` is provided by the notebook runtime
        f"""
        SELECT table_schema, COUNT(*) AS matched
        FROM {catalog}.information_schema.tables
        WHERE table_name IN ('bronze_orders', 'silver_orders', 'gold_daily_revenue')
        GROUP BY table_schema
        ORDER BY matched DESC, table_schema
        """
    ).collect()
    if not candidates:
        raise RuntimeError(
            f"No lakehouse-starter tables found in catalog `{catalog}`. Deploy and run the "
            "pipeline first (`databricks bundle run lakehouse_job -t dev`, or the 00_setup "
            "notebook), or point the `catalog` widget at the right catalog."
        )
    if len(candidates) > 1:
        others = ", ".join(row.table_schema for row in candidates[1:])
        print(
            f"Note: several schemas match ({others}); using `{candidates[0].table_schema}`. "
            "Set the `schema` widget to override."
        )
    return candidates[0].table_schema


SCHEMA = resolve_schema(CATALOG, dbutils.widgets.get("schema").strip())  # noqa: F821
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

spark.sql(f"USE CATALOG {CATALOG}")  # noqa: F821
spark.sql(f"USE SCHEMA {SCHEMA}")  # noqa: F821
print(f"Reading bronze from {CATALOG}.{SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## The landing zone Auto Loader watches
# MAGIC Each job run drops one new JSON file per stream. Auto Loader tracks which
# MAGIC files it has already seen, so a run only ingests what is new.

# COMMAND ----------

raw_files = [
    (stream, f.name, f.size)
    for stream in ("orders", "customers_cdc")
    for f in dbutils.fs.ls(f"{RAW_PATH}/{stream}")  # noqa: F821
]
display(  # noqa: F821
    spark.createDataFrame(raw_files, "stream string, file_name string, size_bytes long")  # noqa: F821
    .orderBy("stream", "file_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## bronze_orders — raw payload plus lineage columns
# MAGIC Note what bronze does *not* do: `status` still has mixed case, `amount`
# MAGIC is whatever the JSON carried, and invalid rows are still present. Cleaning
# MAGIC and validation are silver's job.

# COMMAND ----------

bronze_orders = spark.table("bronze_orders")  # noqa: F821
bronze_orders.printSchema()
display(bronze_orders.limit(20))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Incremental ingestion, made visible
# MAGIC One row per source file: how many records it contributed and when it was
# MAGIC ingested. Run the job again and a new row appears here — the earlier files
# MAGIC are not re-read.

# COMMAND ----------

from pyspark.sql import functions as F  # noqa: E402

display(  # noqa: F821
    bronze_orders.groupBy("_source_file")
    .agg(
        F.count("*").alias("rows_from_file"),
        F.min("_ingested_at").alias("first_ingested_at"),
        F.max("_ingested_at").alias("last_ingested_at"),
    )
    .orderBy(F.col("first_ingested_at").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The raw quality problems bronze deliberately preserves
# MAGIC The seeder plants a NULL `order_id` and a negative `amount` in every batch.
# MAGIC Bronze keeps them; silver's `@dlt.expect_all_or_drop` removes them. Seeing
# MAGIC the count here and the drop in `02_silver_demo` is the whole point.

# COMMAND ----------

display(  # noqa: F821
    bronze_orders.select(
        F.count("*").alias("total_rows"),
        F.sum(F.col("order_id").isNull().cast("int")).alias("null_order_id"),
        F.sum(F.col("customer_id").isNull().cast("int")).alias("null_customer_id"),
        F.sum((F.col("amount") <= 0).cast("int")).alias("non_positive_amount"),
        F.countDistinct("status").alias("distinct_status_values"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## bronze_customers_cdc — the change feed, unprocessed
# MAGIC INSERT / UPDATE / DELETE events in arrival order. Silver turns this into
# MAGIC an SCD Type 2 dimension with `apply_changes()`; here it is still just a log.

# COMMAND ----------

bronze_cdc = spark.table("bronze_customers_cdc")  # noqa: F821
display(bronze_cdc.groupBy("op").agg(F.count("*").alias("events")).orderBy("op"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC `C0001` gets an UPDATE on every run after the first, so it is the clearest
# MAGIC customer to follow from raw event → SCD Type 2 history in `02_silver_demo`.

# COMMAND ----------

display(  # noqa: F821
    bronze_cdc.filter(F.col("customer_id") == "C0001")
    .select("customer_id", "name", "email", "tier", "op", "event_ts", "_source_file")
    .orderBy("event_ts")
)
