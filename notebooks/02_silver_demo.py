# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver.py — interactive demo
# MAGIC
# MAGIC The real silver layer (`src/dlt_pipelines/02_silver.py`) declares DLT tables,
# MAGIC expectations, and CDC wiring. The transformations themselves live in
# MAGIC `src/lakehouse_starter/transforms.py`. This notebook runs those same
# MAGIC functions interactively: cleaning, validating, and reducing an SCD Type 2
# MAGIC customer dimension to its current rows.

# COMMAND ----------

import os
import sys

# Make src/ importable when this notebook runs from a Git folder.
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
project_root = os.path.dirname(os.path.dirname(notebook_path))
sys.path.insert(0, f"/Workspace{project_root}/src")

from lakehouse_starter import transforms  # noqa: E402

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean and validate orders — same logic DLT applies

# COMMAND ----------

raw_orders = spark.createDataFrame(  # noqa: F821 - `spark` is provided by the notebook runtime
    [
        ("o-1", "c-1", "COMPLETED ", "120.50", "2026-08-01T10:15:00"),
        ("o-2", "c-1", "completed", "80.00", "2026-08-01T18:30:00"),
        ("o-3", "c-2", "Cancelled", "45.99", "2026-08-02T09:00:00"),
        ("o-4", None, "completed", "10.00", "2026-08-03T08:20:00"),
        ("o-5", "c-3", "pending", "-5.00", "2026-08-03T11:00:00"),
    ],
    ["order_id", "customer_id", "status", "amount", "order_ts"],
)

silver_orders = transforms.apply_expectations(
    transforms.clean_orders(raw_orders), transforms.ORDER_EXPECTATIONS
)
display(silver_orders)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC Two rows were dropped, exactly as `@dlt.expect_all_or_drop` would:
# MAGIC `o-4` (NULL customer_id) and `o-5` (non-positive amount).

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 → current customers
# MAGIC `apply_changes(stored_as_scd_type=2)` maintains `__START_AT` / `__END_AT`;
# MAGIC the current version of each customer has `__END_AT IS NULL`.

# COMMAND ----------

customers_scd2 = spark.createDataFrame(  # noqa: F821
    [
        ("c-1", "Alice", "alice@old.com", "2026-07-01", "2026-07-20"),
        ("c-1", "Alice", "alice@new.com", "2026-07-20", None),
        ("c-2", "Bob", "bob@mail.com", "2026-07-05", None),
    ],
    ["customer_id", "name", "email", "__START_AT", "__END_AT"],
)

display(transforms.current_customers(customers_scd2))  # noqa: F821
