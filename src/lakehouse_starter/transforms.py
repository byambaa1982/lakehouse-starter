"""Business transformations, kept as pure DataFrame -> DataFrame functions.

Design rule for this template: pipeline files (src/dlt_pipelines/) may only
declare tables and expectations; every non-trivial transformation lives here
so it can be unit-tested without a Databricks cluster.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Statuses an order may legitimately carry after cleaning.
KNOWN_STATUSES = ("pending", "paid", "shipped", "completed", "cancelled")

# Data-quality rules applied by DLT in silver, exported here so the same
# SQL predicates can be exercised by unit tests (see tests/test_transforms.py).
ORDER_EXPECTATIONS = {
    "valid_order_id": "order_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "positive_amount": "amount > 0",
    "known_status": f"status IN {KNOWN_STATUSES}",
}


def clean_orders(df: DataFrame) -> DataFrame:
    """Normalize raw order events into the silver shape.

    - trims/lower-cases status so 'COMPLETED ' == 'completed'
    - casts amount to a proper decimal
    - derives order_date for partitioning-friendly aggregation
    """
    return (
        df.withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
        .withColumn("order_ts", F.col("order_ts").cast("timestamp"))
        .withColumn("order_date", F.to_date(F.col("order_ts")))
    )


def apply_expectations(df: DataFrame, expectations: dict[str, str]) -> DataFrame:
    """Filter a DataFrame with the same predicates DLT enforces.

    DLT applies ORDER_EXPECTATIONS with @dlt.expect_all_or_drop at runtime;
    tests call this helper to prove the predicates do what we think they do.
    """
    combined = " AND ".join(f"({predicate})" for predicate in expectations.values())
    return df.filter(F.expr(combined))


def daily_revenue(orders: DataFrame) -> DataFrame:
    """Gold: one row per day with revenue and order counts.

    Only completed orders count toward revenue; cancelled orders are counted
    separately so the business can watch the cancellation rate.
    """
    return (
        orders.groupBy("order_date")
        .agg(
            F.sum(F.when(F.col("status") == "completed", F.col("amount"))).alias("revenue"),
            F.count("*").alias("order_count"),
            F.sum(F.when(F.col("status") == "cancelled", 1).otherwise(0)).alias("cancelled_count"),
        )
        .withColumn("revenue", F.coalesce(F.col("revenue"), F.lit(0).cast("decimal(18,2)")))
    )


def current_customers(customers_scd2: DataFrame) -> DataFrame:
    """Reduce an SCD Type 2 dimension to its current rows.

    apply_changes(stored_as_scd_type=2) maintains __START_AT / __END_AT
    columns; the current version of each customer has __END_AT IS NULL.
    """
    return customers_scd2.filter(F.col("__END_AT").isNull()).drop("__START_AT", "__END_AT")


def customer_revenue(orders: DataFrame, customers: DataFrame) -> DataFrame:
    """Gold: lifetime value per current customer.

    Customers with no completed orders keep a row (left join) with zeros,
    so BI tools see the whole customer base, not just buyers.
    """
    completed = orders.filter(F.col("status") == "completed")
    per_customer = completed.groupBy("customer_id").agg(
        F.sum("amount").alias("lifetime_value"),
        F.count("*").alias("completed_orders"),
        F.max("order_ts").alias("last_order_ts"),
    )
    return (
        customers.join(per_customer, "customer_id", "left")
        .withColumn("lifetime_value", F.coalesce(F.col("lifetime_value"), F.lit(0).cast("decimal(18,2)")))
        .withColumn("completed_orders", F.coalesce(F.col("completed_orders"), F.lit(0)))
    )
