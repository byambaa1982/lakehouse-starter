"""Silver layer: validated orders + an SCD Type 2 customer dimension from CDC.

Pipeline files stay thin: table declarations, expectations, and CDC wiring.
The actual transformations live in src/lakehouse_starter/transforms.py where
plain pytest can reach them.
"""

import sys

# Make the shared library importable. DLT executes pipeline source as notebook
# cells, so `__file__` does not exist here — the root is passed in as the
# `source_path` pipeline configuration value instead (see resources/pipeline.yml).
sys.path.insert(0, f"{spark.conf.get('source_path')}/src")  # noqa: F821 - `spark` is provided by the DLT runtime

import dlt  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse_starter import transforms  # noqa: E402


@dlt.table(
    name="silver_orders",
    comment="Cleaned, validated orders. Change Data Feed is enabled so downstream consumers can read increments.",
    table_properties={
        "quality": "silver",
        "delta.enableChangeDataFeed": "true",
    },
)
@dlt.expect_all_or_drop(transforms.ORDER_EXPECTATIONS)
def silver_orders():
    return transforms.clean_orders(dlt.read_stream("bronze_orders"))


# SCD Type 2 customer dimension: apply_changes() (AUTO CDC) turns the raw
# CDC event stream into a queryable dimension with full history.
dlt.create_streaming_table(
    name="silver_customers",
    comment="Customer dimension with full history (SCD Type 2) built from the CDC feed.",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target="silver_customers",
    source="bronze_customers_cdc",
    keys=["customer_id"],
    sequence_by=F.col("event_ts"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    except_column_list=["op", "_ingested_at", "_source_file"],
    stored_as_scd_type=2,
)
