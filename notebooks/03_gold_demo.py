# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold — business aggregates, recomputed from the real silver tables
# MAGIC
# MAGIC The gold layer (`src/dlt_pipelines/03_gold.py`) is two `@dlt.table`
# MAGIC declarations that call `transforms.daily_revenue` and
# MAGIC `transforms.customer_revenue`. This notebook reads the **real
# MAGIC `silver_orders` and `silver_customers` tables**, runs those same functions,
# MAGIC and reconciles the result against the `gold_*` tables the pipeline wrote.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "")  # noqa: F821 - blank = find the schema automatically
dbutils.widgets.text("source_root", "")  # noqa: F821 - override if src/ lives elsewhere

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821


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
    """Locate the repo root so `src/` is importable (see 02_silver_demo)."""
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

silver_orders = spark.table("silver_orders")  # noqa: F821
current_customers = transforms.current_customers(spark.table("silver_customers"))  # noqa: F821
print(f"{CATALOG}.{SCHEMA}: {silver_orders.count()} silver orders, {current_customers.count()} current customers")

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_daily_revenue — revenue, volume, and cancellations per day
# MAGIC Only `completed` orders count toward revenue; cancellations are tracked
# MAGIC separately so the business can watch the cancellation rate rather than
# MAGIC having it silently netted out of the total.

# COMMAND ----------

daily_revenue = transforms.daily_revenue(silver_orders)
display(daily_revenue.orderBy(F.col("order_date").desc()))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_customer_revenue — lifetime value per current customer
# MAGIC A left join, so customers with no completed orders keep a row with zeros
# MAGIC and BI tools see the whole customer base, not just buyers.

# COMMAND ----------

customer_revenue = transforms.customer_revenue(silver_orders, current_customers)
display(customer_revenue.orderBy(F.col("lifetime_value").desc()).limit(25))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Customers who exist in the dimension but have never completed an order —
# MAGIC the rows a plain inner join would have dropped.

# COMMAND ----------

display(customer_revenue.filter(F.col("completed_orders") == 0).limit(25))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reconcile against the tables the pipeline actually wrote
# MAGIC Same functions, same inputs — so the recomputed frames should be identical
# MAGIC to the published `gold_*` tables. `exceptAll` in both directions catches
# MAGIC drift in either.

# COMMAND ----------


def reconcile(name: str, recomputed, columns: list[str]) -> None:
    published = spark.table(name).select(*columns)  # noqa: F821
    mine = recomputed.select(*columns)
    only_published = published.exceptAll(mine).count()
    only_recomputed = mine.exceptAll(published).count()
    status = "MATCH" if only_published == only_recomputed == 0 else "MISMATCH"
    print(
        f"{name:22s} published={published.count():6d}  recomputed={mine.count():6d}  "
        f"only_in_published={only_published}  only_in_notebook={only_recomputed}  -> {status}"
    )


reconcile("gold_daily_revenue", daily_revenue, ["order_date", "revenue", "order_count", "cancelled_count"])
reconcile(
    "gold_customer_revenue",
    customer_revenue,
    ["customer_id", "lifetime_value", "completed_orders"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC A mismatch here means the deployed pipeline is running older code than this
# MAGIC repo — redeploy with `databricks bundle deploy -t dev` and refresh the
# MAGIC pipeline. Next: `04_pipeline_observability` reads the DLT event log to show
# MAGIC expectation pass/fail counts and update outcomes over time.
