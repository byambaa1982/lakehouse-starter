# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline observability — data quality from the DLT event log
# MAGIC
# MAGIC Every Lakeflow/DLT pipeline writes a structured **event log**: expectation
# MAGIC pass/fail counts, dropped-row counts, flow progress, and update outcomes.
# MAGIC This notebook turns that log into three practical views for the
# MAGIC lakehouse-starter pipeline: expectation health, dropped-records trend,
# MAGIC and recent update outcomes.
# MAGIC
# MAGIC Works against any table the pipeline manages — we use `silver_orders`,
# MAGIC since that's where `ORDER_EXPECTATIONS` are enforced.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "")  # noqa: F821 - blank = find the schema automatically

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


SCHEMA = resolve_schema(CATALOG, dbutils.widgets.get("schema").strip())  # noqa: F821
SILVER_ORDERS = f"{CATALOG}.{SCHEMA}.silver_orders"
print(f"Reading event log for: {SILVER_ORDERS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Expectation health — pass/fail totals per rule
# MAGIC One row per expectation defined in `transforms.ORDER_EXPECTATIONS`.
# MAGIC A rising `failed_records` on `positive_amount` or `known_status` usually
# MAGIC means an upstream producer changed its payload.

# COMMAND ----------

expectations_summary = spark.sql(  # noqa: F821 - `spark` is provided by the notebook runtime
    f"""
    SELECT
      expectation.dataset,
      expectation.name AS expectation,
      SUM(expectation.passed_records) AS passed_records,
      SUM(expectation.failed_records) AS failed_records,
      ROUND(
        100 * SUM(expectation.failed_records)
          / NULLIF(SUM(expectation.passed_records) + SUM(expectation.failed_records), 0),
        2
      ) AS failure_pct
    FROM (
      SELECT explode(
        from_json(
          details:flow_progress.data_quality.expectations,
          'array<struct<name string, dataset string, passed_records bigint, failed_records bigint>>'
        )
      ) AS expectation
      FROM event_log(TABLE({SILVER_ORDERS}))
      WHERE event_type = 'flow_progress'
    )
    GROUP BY expectation.dataset, expectation.name
    ORDER BY failed_records DESC
    """
)
display(expectations_summary)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Dropped records per update — is quality getting better or worse?
# MAGIC `expect_all_or_drop` silently removes bad rows; this shows how many,
# MAGIC update by update, so a bad batch is visible the day it happens.

# COMMAND ----------

dropped_trend = spark.sql(  # noqa: F821
    f"""
    SELECT
      date_trunc('hour', timestamp) AS update_hour,
      origin.update_id,
      SUM(CAST(details:flow_progress.data_quality.dropped_records AS BIGINT)) AS dropped_records
    FROM event_log(TABLE({SILVER_ORDERS}))
    WHERE event_type = 'flow_progress'
      AND details:flow_progress.data_quality.dropped_records IS NOT NULL
    GROUP BY date_trunc('hour', timestamp), origin.update_id
    ORDER BY update_hour DESC
    LIMIT 50
    """
)
display(dropped_trend)  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Recent update outcomes — did the pipeline actually run?
# MAGIC The last state per update: COMPLETED means healthy; FAILED or CANCELED
# MAGIC deserve a look at the pipeline UI. Pair this with the daily `lakehouse_job`
# MAGIC schedule to confirm the pipeline is refreshing as planned.

# COMMAND ----------

recent_updates = spark.sql(  # noqa: F821
    f"""
    SELECT
      origin.update_id,
      MAX(timestamp) AS last_event_at,
      MAX_BY(details:update_progress.state, timestamp) AS final_state
    FROM event_log(TABLE({SILVER_ORDERS}))
    WHERE event_type = 'update_progress'
    GROUP BY origin.update_id
    ORDER BY last_event_at DESC
    LIMIT 20
    """
)
display(recent_updates)  # noqa: F821
