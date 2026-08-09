# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze.py — interactive demo
# MAGIC
# MAGIC The real bronze layer (`src/dlt_pipelines/01_bronze.py`) uses Auto Loader
# MAGIC inside a Lakeflow/DLT pipeline, which can't run interactively. This notebook
# MAGIC reproduces what bronze *does* — land raw events untouched and stamp lineage
# MAGIC columns — on a small in-memory sample so you can see the shape it produces.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## Simulate raw order events arriving from the landing volume

# COMMAND ----------

raw_orders = spark.createDataFrame(  # noqa: F821 - `spark` is provided by the notebook runtime
    [
        ("o-1", "c-1", "COMPLETED ", "120.50", "2026-08-01T10:15:00"),
        ("o-2", "c-1", "completed", "80.00", "2026-08-01T18:30:00"),
        ("o-3", "c-2", "Cancelled", "45.99", "2026-08-02T09:00:00"),
    ],
    ["order_id", "customer_id", "status", "amount", "order_ts"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add the same lineage columns the pipeline adds
# MAGIC Bronze keeps data byte-for-byte as it arrived; it only appends
# MAGIC `_ingested_at` and `_source_file` so every row can be traced back.

# COMMAND ----------

bronze_orders = raw_orders.withColumn("_ingested_at", F.current_timestamp()).withColumn(
    "_source_file", F.lit("/Volumes/main/lakehouse_starter/raw/orders/batch_0001.jsonl")
)
display(bronze_orders)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC In the actual pipeline this is done with `spark.readStream.format("cloudFiles")`
# MAGIC (Auto Loader), which ingests **incrementally** — each pipeline update picks up
# MAGIC only files it hasn't seen before. See `src/dlt_pipelines/01_bronze.py`.
