# Databricks notebook source
# MAGIC %md
# MAGIC # transforms.py — step through the library on real data
# MAGIC
# MAGIC This notebook walks `src/lakehouse_starter/transforms.py` one function at a
# MAGIC time, using rows from the real `bronze_orders` table as input. The module
# MAGIC itself stays a plain Python file — that is deliberate, since the DLT
# MAGIC pipeline files and the pytest suite both import it — while this file
# MAGIC carries the `# Databricks notebook source` marker and opens as a notebook.
# MAGIC
# MAGIC For the layer-by-layer tour, use `01_bronze_demo` → `03_gold_demo` instead.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "")  # noqa: F821 - blank = find the schema automatically
dbutils.widgets.text("source_root", "")  # noqa: F821
dbutils.widgets.text("sample_rows", "10")  # noqa: F821

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821
SAMPLE_ROWS = int(dbutils.widgets.get("sample_rows"))  # noqa: F821


def resolve_schema(catalog: str, requested: str) -> str:
    """Return the schema holding the medallion tables (see 02_silver_demo)."""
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


def project_root() -> str:
    """Locate the repo root so `src/` is importable from a Git folder or a job."""
    override = dbutils.widgets.get("source_root").rstrip("/")  # noqa: F821
    if override:
        return override
    path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
    return f"/Workspace{os.path.dirname(os.path.dirname(path))}"


sys.path.insert(0, f"{project_root()}/src")

from pyspark.sql import functions as F  # noqa: E402

from lakehouse_starter import transforms  # noqa: E402

SCHEMA = resolve_schema(CATALOG, dbutils.widgets.get("schema").strip())  # noqa: F821
spark.sql(f"USE CATALOG {CATALOG}")  # noqa: F821 - `spark` is provided by the notebook runtime
spark.sql(f"USE SCHEMA {SCHEMA}")  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Raw orders, straight from bronze
# MAGIC Genuinely messy: the seeder plants a NULL `order_id` and a negative
# MAGIC `amount` in every batch, and Auto Loader preserves whatever the JSON said.
# MAGIC We take a small deterministic sample plus every known-bad row, so the
# MAGIC downstream cells always have something to show.

# COMMAND ----------

bronze_orders = spark.table("bronze_orders")  # noqa: F821
bad_rows = bronze_orders.filter(F.col("order_id").isNull() | (F.col("amount") <= 0))
raw_orders = bronze_orders.orderBy("order_id").limit(SAMPLE_ROWS).unionByName(bad_rows).distinct()

display(raw_orders.select("order_id", "customer_id", "status", "amount", "order_ts"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## clean_orders — normalize into the silver shape
# MAGIC Trims and lower-cases `status`, casts `amount` to `decimal(18,2)` and
# MAGIC `order_ts` to a timestamp, and derives `order_date`.

# COMMAND ----------

cleaned = transforms.clean_orders(raw_orders)
display(cleaned.select("order_id", "customer_id", "status", "amount", "order_ts", "order_date"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## apply_expectations — the same predicates DLT enforces
# MAGIC `ORDER_EXPECTATIONS` is one dict, enforced by
# MAGIC `@dlt.expect_all_or_drop` in the pipeline and by pytest locally. Here it
# MAGIC is applied by hand so you can see exactly which rows it removes.

# COMMAND ----------

print(transforms.ORDER_EXPECTATIONS)
validated = transforms.apply_expectations(cleaned, transforms.ORDER_EXPECTATIONS)
print(f"{cleaned.count()} rows in -> {validated.count()} rows kept")
display(validated.select("order_id", "customer_id", "status", "amount", "order_date"))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## daily_revenue — gold aggregate

# COMMAND ----------

display(transforms.daily_revenue(validated).orderBy(F.col("order_date").desc()))  # noqa: F821
