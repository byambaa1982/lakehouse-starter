"""Unit tests for the shared transformation library.

These run on a laptop or in CI with plain pyspark — no Databricks workspace,
which is the whole point of keeping business logic out of the pipeline files. test
"""

from datetime import datetime

from lakehouse_starter import transforms


def _orders(spark, rows):
    return spark.createDataFrame(
        rows, "order_id string, customer_id string, order_ts string, amount double, status string"
    )

#test
def test_clean_orders_normalizes_status_and_derives_order_date(spark):
    df = _orders(spark, [("o1", "c1", "2026-07-01T10:30:00", 42.0, "  COMPLETED ")])
    row = transforms.clean_orders(df).first()

    assert row.status == "completed"
    assert str(row.order_date) == "2026-07-01"
    assert float(row.amount) == 42.0


def test_expectations_drop_bad_rows_and_keep_good_ones(spark):
    df = transforms.clean_orders(
        _orders(
            spark,
            [
                ("good", "c1", "2026-07-01T10:00:00", 10.0, "paid"),
                (None, "c1", "2026-07-01T10:00:00", 10.0, "paid"),       # null order_id
                ("neg", "c1", "2026-07-01T10:00:00", -5.0, "paid"),      # negative amount
                ("weird", "c1", "2026-07-01T10:00:00", 10.0, "mystery"), # unknown status
            ],
        )
    )
    kept = transforms.apply_expectations(df, transforms.ORDER_EXPECTATIONS)

    assert [r.order_id for r in kept.collect()] == ["good"]


def test_daily_revenue_counts_only_completed_orders_as_revenue(spark):
    df = transforms.clean_orders(
        _orders(
            spark,
            [
                ("o1", "c1", "2026-07-01T09:00:00", 100.0, "completed"),
                ("o2", "c2", "2026-07-01T11:00:00", 50.0, "completed"),
                ("o3", "c3", "2026-07-01T12:00:00", 999.0, "cancelled"),
                ("o4", "c4", "2026-07-02T12:00:00", 25.0, "pending"),
            ],
        )
    )
    result = {str(r.order_date): r for r in transforms.daily_revenue(df).collect()}

    assert float(result["2026-07-01"].revenue) == 150.0
    assert result["2026-07-01"].order_count == 3
    assert result["2026-07-01"].cancelled_count == 1
    assert float(result["2026-07-02"].revenue) == 0.0  # pending isn't revenue yet


def test_current_customers_filters_scd2_history(spark):
    df = spark.createDataFrame(
        [
            ("c1", "Old Name", datetime(2026, 1, 1), datetime(2026, 6, 1)),
            ("c1", "New Name", datetime(2026, 6, 1), None),
            ("c2", "Only Version", datetime(2026, 3, 1), None),
        ],
        "customer_id string, name string, __START_AT timestamp, __END_AT timestamp",
    )
    current = transforms.current_customers(df)
    names = {r.customer_id: r.name for r in current.collect()}

    assert names == {"c1": "New Name", "c2": "Only Version"}
    assert "__START_AT" not in current.columns


def test_customer_revenue_computes_lifetime_value_with_zero_for_no_orders(spark):
    orders = transforms.clean_orders(
        _orders(
            spark,
            [
                ("o1", "c1", "2026-07-01T09:00:00", 100.0, "completed"),
                ("o2", "c1", "2026-07-02T09:00:00", 60.0, "completed"),
                ("o3", "c1", "2026-07-03T09:00:00", 40.0, "cancelled"),
            ],
        )
    )
    customers = spark.createDataFrame([("c1", "Buyer"), ("c2", "Browser")], "customer_id string, name string")

    result = {r.customer_id: r for r in transforms.customer_revenue(orders, customers).collect()}

    assert float(result["c1"].lifetime_value) == 160.0
    assert result["c1"].completed_orders == 2
    assert float(result["c2"].lifetime_value) == 0.0
