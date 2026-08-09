# Databricks notebook source
# MAGIC %md
# MAGIC # transforms.py — interactive demo
# MAGIC
# MAGIC This notebook exercises the pure functions in `src/lakehouse_starter/transforms.py`
# MAGIC against a small in-memory sample, so you can explore the transformations
# MAGIC without running the pipeline. The module itself stays a plain Python file
# MAGIC (that's deliberate — the DLT pipeline files and the pytest suite import it),
# MAGIC while this file carries the `# Databricks notebook source` marker and opens
# MAGIC as a notebook in the workspace.

# COMMAND ----------

# DBTITLE 1,Cell 2
import sys
import os

# Make src/ importable when this notebook runs from a Git folder.
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
project_root = os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, f"/Workspace{project_root}/src")

from lakehouse_starter import transforms

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample raw orders
# MAGIC Deliberately messy: mixed-case / padded statuses, string amounts and timestamps.

# COMMAND ----------

raw_orders = spark.createDataFrame(  # noqa: F821 - `spark` is provided by the notebook runtime
    [
        ("o-1", "c-1", "COMPLETED ", "120.50", "2026-08-01T10:15:00"),
        ("o-2", "c-1", "completed", "80.00", "2026-08-01T18:30:00"),
        ("o-3", "c-2", "Cancelled", "45.99", "2026-08-02T09:00:00"),
        ("o-4", "c-3", "pending", "300.00", "2026-08-02T14:45:00"),
        ("o-5", None, "completed", "10.00", "2026-08-03T08:20:00"),
    ],
    ["order_id", "customer_id", "status", "amount", "order_ts"],
)
display(raw_orders)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## clean_orders — normalize into the silver shape

# COMMAND ----------

cleaned = transforms.clean_orders(raw_orders)
display(cleaned)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## apply_expectations — the same predicates DLT enforces
# MAGIC The row with a NULL `customer_id` is dropped, mirroring
# MAGIC `@dlt.expect_all_or_drop(ORDER_EXPECTATIONS)` in the silver layer.

# COMMAND ----------

validated = transforms.apply_expectations(cleaned, transforms.ORDER_EXPECTATIONS)
display(validated)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## daily_revenue — gold aggregate

# COMMAND ----------

display(transforms.daily_revenue(validated))  # noqa: F821
