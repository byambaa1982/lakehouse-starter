# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver — the same transforms, run against real bronze data
# MAGIC
# MAGIC The silver layer (`src/dlt_pipelines/02_silver.py`) is thin on purpose: it
# MAGIC declares tables, attaches `ORDER_EXPECTATIONS`, and wires CDC. The logic
# MAGIC lives in `src/lakehouse_starter/transforms.py`.
# MAGIC
# MAGIC This notebook reads the **real `bronze_orders` table**, runs those same
# MAGIC functions on it, and checks the result against the `silver_orders` table
# MAGIC DLT produced. If the two disagree, the notebook says so — that is a much
# MAGIC more useful demo than a hand-written DataFrame that always agrees.

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "")  # noqa: F821 - blank = find the schema automatically
dbutils.widgets.text("source_root", "")  # noqa: F821 - override if src/ lives elsewhere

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


def project_root() -> str:
    """Locate the repo root so `src/` is importable.

    Works from a Git folder and from a bundle-deployed job, where the notebook
    sits in <root>/notebooks/. The `source_root` widget overrides both.
    """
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
print(f"Reading {CATALOG}.{SCHEMA} with transforms from {project_root()}/src")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze in, silver out — recomputed here
# MAGIC `clean_orders` normalizes status casing, casts `amount` to
# MAGIC `decimal(18,2)`, and derives `order_date`. `apply_expectations` applies the
# MAGIC exact predicates DLT enforces with `@dlt.expect_all_or_drop`.

# COMMAND ----------

bronze_orders = spark.table("bronze_orders")  # noqa: F821
cleaned = transforms.clean_orders(bronze_orders)
recomputed_silver = transforms.apply_expectations(cleaned, transforms.ORDER_EXPECTATIONS)

display(recomputed_silver.select("order_id", "customer_id", "status", "amount", "order_ts", "order_date").limit(20))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## Which rows get dropped, and by which rule
# MAGIC Every expectation evaluated against real bronze rows. `failed` is what
# MAGIC `expect_all_or_drop` removes; `04_pipeline_observability` reads the same
# MAGIC numbers back out of the DLT event log.

# COMMAND ----------

expectation_report = cleaned.select(
    *[
        F.sum((~F.expr(predicate).eqNullSafe(True)).cast("int")).alias(f"failed__{name}")
        for name, predicate in transforms.ORDER_EXPECTATIONS.items()
    ],
    F.count("*").alias("bronze_rows"),
)
display(expectation_report)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC The offending rows themselves — useful when a producer changes its payload
# MAGIC and the drop count suddenly jumps.

# COMMAND ----------

kept = " AND ".join(f"({p})" for p in transforms.ORDER_EXPECTATIONS.values())
display(  # noqa: F821
    cleaned.filter(~F.expr(kept).eqNullSafe(True))
    .select("order_id", "customer_id", "status", "amount", "order_ts", "_source_file")
    .limit(50)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Does the DLT table match what these functions produce?
# MAGIC `silver_orders` was written by the pipeline; `recomputed_silver` was just
# MAGIC derived from bronze in this notebook. Same inputs, same code — the counts
# MAGIC should match.

# COMMAND ----------

silver_orders = spark.table("silver_orders")  # noqa: F821
bronze_count = bronze_orders.count()
recomputed_count = recomputed_silver.count()
silver_count = silver_orders.count()

print(f"bronze_orders rows          : {bronze_count}")
print(f"recomputed here (this NB)   : {recomputed_count}   (dropped {bronze_count - recomputed_count})")
print(f"silver_orders table (DLT)   : {silver_count}")
print("MATCH" if recomputed_count == silver_count else "MISMATCH — pipeline and transforms have drifted")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 — real history, not a mock
# MAGIC `apply_changes(stored_as_scd_type=2)` maintains `__START_AT` / `__END_AT`
# MAGIC on `silver_customers`. Customers with more than one version are the ones
# MAGIC whose CDC feed carried an UPDATE.

# COMMAND ----------

silver_customers = spark.table("silver_customers")  # noqa: F821
versions_per_customer = silver_customers.groupBy("customer_id").agg(F.count("*").alias("versions"))
display(versions_per_customer.orderBy(F.col("versions").desc()).limit(20))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Full history for `C0001` — the seeder guarantees it receives an UPDATE on
# MAGIC every run after the first, so its row count here grows run over run. The
# MAGIC row with `__END_AT IS NULL` is the current one.

# COMMAND ----------

display(  # noqa: F821
    silver_customers.filter(F.col("customer_id") == "C0001")
    .select("customer_id", "name", "email", "tier", "__START_AT", "__END_AT")
    .orderBy("__START_AT")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## current_customers — collapse the dimension to today's truth
# MAGIC This is exactly what the gold layer joins against.

# COMMAND ----------

current = transforms.current_customers(silver_customers)
print(f"silver_customers rows (all versions): {silver_customers.count()}")
print(f"current customers                   : {current.count()}")
display(current.orderBy("customer_id").limit(20))  # noqa: F821
