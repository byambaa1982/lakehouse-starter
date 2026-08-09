"""Gold layer: business-ready aggregates for BI and downstream consumers."""

import sys

# `__file__` is undefined in the DLT runtime; see the note in 02_silver.py.
sys.path.insert(0, f"{spark.conf.get('source_path')}/src")  # noqa: F821 - `spark` is provided by the DLT runtime

import dlt  # noqa: E402

from lakehouse_starter import transforms  # noqa: E402


@dlt.table(
    name="gold_daily_revenue",
    comment="Revenue, order volume, and cancellations per day.",
    table_properties={"quality": "gold"},
)
def gold_daily_revenue():
    return transforms.daily_revenue(dlt.read("silver_orders"))


@dlt.table(
    name="gold_customer_revenue",
    comment="Lifetime value per current customer (SCD2 current rows only).",
    table_properties={"quality": "gold"},
)
def gold_customer_revenue():
    customers = transforms.current_customers(dlt.read("silver_customers"))
    return transforms.customer_revenue(dlt.read("silver_orders"), customers)
