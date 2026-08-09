"""Edge-case tests for the shared transformation library.

Complements test_transforms.py: these cover malformed input values, rows that
should disappear entirely, and aggregate behavior on empty input — the cases
that bite in production but rarely show up in happy-path demos.
"""

from datetime import datetime

from lakehouse_starter import transforms


def _orders(spark, rows):
    return spark.createDataFrame(
        rows, "order_id string, customer_id string, order_ts string, amount string, status string"
    )


def test_clean_orders_turns_unparseable_values_into_nulls(spark):
    df = _orders(spark, [("o1", "c1", "not-a-timestamp", "not-a-number", "paid")])
    row = transforms.clean_orders(df).first()

    assert row.amount is None
    assert row.order_ts is None
    assert row.order_date is None


def test_expectations_drop_rows_with_unparseable_amounts(spark):
    # A NULL amount makes `amount > 0` evaluate to NULL, which filter() treats
    # as false — so corrupt amounts are dropped, not silently kept.
    df = transforms.clean_orders(
        _orders(
            spark,
            [
                ("good", "c1", "2026-07-01T10:00:00", "10.0", "paid"),
                ("corrupt", "c1", "2026-07-01T10:00:00", "ten dollars", "paid"),
            ],
        )
    )
    kept = transforms.apply_expectations(df, transforms.ORDER_EXPECTATIONS)

    assert [r.order_id for r in kept.collect()] == ["good"]


def test_expectations_drop_rows_with_null_customer_id(spark):
    df = transforms.clean_orders(
        _orders(
            spark,
            [
                ("o1", "c1", "2026-07-01T10:00:00", "10.0", "paid"),
                ("o2", None, "2026-07-01T11:00:00", "20.0", "paid"),
            ],
        )
    )
    kept = transforms.apply_expectations(df, transforms.ORDER_EXPECTATIONS)

    assert [r.order_id for r in kept.collect()] == ["o1"]


def test_daily_revenue_on_empty_input_returns_empty_result_with_schema(spark):
    df = transforms.clean_orders(_orders(spark, []))
    result = transforms.daily_revenue(df)

    assert result.count() == 0
    assert set(result.columns) == {"order_date", "revenue", "order_count", "cancelled_count"}


def test_current_customers_drops_customers_with_no_current_version(spark):
    # A customer whose every SCD2 version is closed (e.g. a CDC DELETE) has no
    # row with __END_AT IS NULL and must vanish from the current view.
    df = spark.createDataFrame(
        [
            ("gone", "Deleted Customer", datetime(2026, 1, 1), datetime(2026, 5, 1)),
            ("here", "Active Customer", datetime(2026, 2, 1), None),
        ],
        "customer_id string, name string, __START_AT timestamp, __END_AT timestamp",
    )
    current = transforms.current_customers(df)

    assert [r.customer_id for r in current.collect()] == ["here"]


def test_customer_revenue_last_order_ts_ignores_non_completed_orders(spark):
    orders = transforms.clean_orders(
        _orders(
            spark,
            [
                ("o1", "c1", "2026-07-01T09:00:00", "100.0", "completed"),
                ("o2", "c1", "2026-07-05T09:00:00", "50.0", "cancelled"),  # newer but not completed
            ],
        )
    )
    customers = spark.createDataFrame([("c1", "Buyer")], "customer_id string, name string")
    row = transforms.customer_revenue(orders, customers).first()

    assert row.last_order_ts == datetime(2026, 7, 1, 9, 0, 0)
    assert row.completed_orders == 1
