# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold.py — interactive demo
# MAGIC
# MAGIC The real gold layer (`src/dlt_pipelines/03_gold.py`) reads the silver tables
# MAGIC and materializes business aggregates. This notebook runs the same
# MAGIC `transforms` functions on an in-memory silver-shaped sample: revenue per day
# MAGIC and lifetime value per current customer.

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
# MAGIC ## Silver-shaped inputs

# COMMAND ----------

silver_orders = transforms.clean_orders(
    spark.createDataFrame(  # noqa: F821 - `spark` is provided by the notebook runtime
        [
            ("o-1", "c-1", "completed", "120.50", "2026-08-01T10:15:00"),
            ("o-2", "c-1", "completed", "80.00", "2026-08-01T18:30:00"),
            ("o-3", "c-2", "cancelled", "45.99", "2026-08-02T09:00:00"),
            ("o-4", "c-2", "completed", "300.00", "2026-08-02T14:45:00"),
            ("o-5", "c-3", "pending", "10.00", "2026-08-03T08:20:00"),
        ],
        ["order_id", "customer_id", "status", "amount", "order_ts"],
    )
)

current_customers = spark.createDataFrame(  # noqa: F821
    [
        ("c-1", "Alice", "alice@new.com"),
        ("c-2", "Bob", "bob@mail.com"),
        ("c-3", "Chris", "chris@mail.com"),
        ("c-4", "Diana", "diana@mail.com"),
    ],
    ["customer_id", "name", "email"],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_daily_revenue — revenue, volume, and cancellations per day
# MAGIC Only completed orders count toward revenue; cancellations are tracked
# MAGIC separately so the business can watch the cancellation rate.

# COMMAND ----------

display(transforms.daily_revenue(silver_orders))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold_customer_revenue — lifetime value per current customer
# MAGIC Diana has no completed orders but keeps a row (left join) with zeros,
# MAGIC so BI tools see the whole customer base, not just buyers.

# COMMAND ----------

display(transforms.customer_revenue(silver_orders, current_customers))  # noqa: F821
