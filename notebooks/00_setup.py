# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup — one-click environment for the demo notebooks
# MAGIC
# MAGIC Creates everything the demos (and the real pipeline) need, idempotently:
# MAGIC
# MAGIC 1. **Catalog, schema, and raw volume** (`CREATE ... IF NOT EXISTS`)
# MAGIC 2. **Sample data** — an orders batch plus a customer CDC batch, in the same
# MAGIC    format `src/jobs/seed_sample_data.py` produces
# MAGIC 3. **The Lakeflow/DLT pipeline** — created via the Databricks SDK if it
# MAGIC    doesn't exist, then run once so `bronze_* / silver_* / gold_*` tables
# MAGIC    and the event log (used by `04_pipeline_observability`) exist
# MAGIC
# MAGIC Re-running is safe: each run appends one more batch and refreshes the
# MAGIC pipeline, which is exactly how the daily job behaves.

# COMMAND ----------

import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_catalog")  # noqa: F821 - `dbutils` is provided by the notebook runtime
dbutils.widgets.text("schema", "lakehouse_starter")  # noqa: F821
dbutils.widgets.text("run_pipeline", "true")  # noqa: F821

CATALOG = dbutils.widgets.get("catalog")  # noqa: F821
SCHEMA = dbutils.widgets.get("schema")  # noqa: F821
RUN_PIPELINE = dbutils.widgets.get("run_pipeline").strip().lower() == "true"  # noqa: F821
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
PIPELINE_NAME = f"lakehouse-starter-demo-{CATALOG}-{SCHEMA}"
print(f"Target: {CATALOG}.{SCHEMA}  |  raw volume: {RAW_PATH}  |  pipeline: {PIPELINE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Catalog, schema, raw volume

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")  # noqa: F821 - `spark` is provided by the notebook runtime
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")  # noqa: F821
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.raw")  # noqa: F821
print("catalog, schema, and raw volume ready")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Seed one batch of sample data
# MAGIC Same shapes as `src/jobs/seed_sample_data.py`: realistic orders (plus two
# MAGIC deliberately bad rows so silver expectations have work to do) and customer
# MAGIC CDC events. The first run INSERTs the whole customer pool; later runs send
# MAGIC UPDATEs and the occasional DELETE so SCD Type 2 history accrues.

# COMMAND ----------

RNG = random.Random()
FIRST_NAMES = ["Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Quinn"]
LAST_NAMES = ["Chen", "Garcia", "Smith", "Patel", "Kim", "Nguyen", "Lopez", "Johnson"]
TIERS = ["free", "plus", "enterprise"]
STATUSES = ["pending", "paid", "shipped", "completed", "completed", "completed", "cancelled"]
CUSTOMER_POOL = [f"C{i:04d}" for i in range(1, 101)]


def _write_jsonl(directory: str, rows: list[dict]) -> str:
    Path(directory).mkdir(parents=True, exist_ok=True)
    path = f"{directory}/batch_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{uuid.uuid4().hex[:6]}.json"
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return path


def make_orders(n: int) -> list[dict]:
    now = datetime.now(timezone.utc)
    rows = [
        {
            "order_id": uuid.uuid4().hex,
            "customer_id": RNG.choice(CUSTOMER_POOL),
            "order_ts": (now - timedelta(minutes=RNG.randint(0, 1440))).isoformat(),
            "amount": round(RNG.uniform(5, 500), 2),
            "currency": "USD",
            "status": RNG.choice(STATUSES),
        }
        for _ in range(n)
    ]
    base = {"customer_id": RNG.choice(CUSTOMER_POOL), "order_ts": now.isoformat(), "currency": "USD", "status": "paid"}
    rows.append({**base, "order_id": None, "amount": 10.0})
    rows.append({**base, "order_id": uuid.uuid4().hex, "amount": -3.5})
    return rows


def _customer_event(customer_id: str, op: str) -> dict:
    return {
        "customer_id": customer_id,
        "name": f"{RNG.choice(FIRST_NAMES)} {RNG.choice(LAST_NAMES)}",
        "email": f"user{RNG.randint(1, 9999)}@example.com",
        "tier": RNG.choice(TIERS),
        "op": op,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def make_customer_events(n: int, initial_load: bool) -> list[dict]:
    if initial_load:
        return [_customer_event(customer_id, "INSERT") for customer_id in CUSTOMER_POOL]
    rows = [_customer_event("C0001", "UPDATE")]
    for _ in range(n - 1):
        time.sleep(0.001)  # keeps event_ts (sequence_by) strictly increasing
        rows.append(_customer_event(RNG.choice(CUSTOMER_POOL), RNG.choices(["UPDATE", "DELETE"], weights=[9, 1])[0]))
    return rows


orders_file = _write_jsonl(f"{RAW_PATH}/orders", make_orders(RNG.randint(80, 150)))
cdc_directory = f"{RAW_PATH}/customers_cdc"
initial_load = not any(Path(cdc_directory).glob("*.json"))
cdc_file = _write_jsonl(cdc_directory, make_customer_events(RNG.randint(20, 40), initial_load))
print(f"Wrote orders batch:       {orders_file}")
print(f"Wrote customer CDC batch: {cdc_file} (initial_load={initial_load})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Create (or reuse) the pipeline and run it
# MAGIC Uses the Databricks SDK with the notebook's own auth. The pipeline points
# MAGIC at the repo's `src/dlt_pipelines/*.py` files, so it is the same medallion
# MAGIC flow the Asset Bundle deploys — just created from a notebook instead of
# MAGIC `databricks bundle deploy`. Set the `run_pipeline` widget to `false` to
# MAGIC skip this step.

# COMMAND ----------

from databricks.sdk import WorkspaceClient  # noqa: E402
from databricks.sdk.service.pipelines import FileLibrary, PipelineLibrary  # noqa: E402

notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # noqa: F821
repo_root = os.path.dirname(os.path.dirname(notebook_path))
pipeline_sources = [
    f"/Workspace{repo_root}/src/dlt_pipelines/01_bronze.py",
    f"/Workspace{repo_root}/src/dlt_pipelines/02_silver.py",
    f"/Workspace{repo_root}/src/dlt_pipelines/03_gold.py",
]

w = WorkspaceClient()
pipeline = next(iter(w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'")), None)
if pipeline is None:
    created = w.pipelines.create(
        name=PIPELINE_NAME,
        serverless=True,
        catalog=CATALOG,
        schema=SCHEMA,
        continuous=False,
        development=True,
        libraries=[PipelineLibrary(file=FileLibrary(path=p)) for p in pipeline_sources],
        # source_path lets the silver/gold files import lakehouse_starter — the
        # DLT runtime defines no __file__, so the root has to be passed in.
        configuration={"raw_data_path": RAW_PATH, "source_path": f"/Workspace{repo_root}"},
    )
    pipeline_id = created.pipeline_id
    print(f"Created pipeline {PIPELINE_NAME} ({pipeline_id})")
else:
    pipeline_id = pipeline.pipeline_id
    print(f"Reusing existing pipeline {PIPELINE_NAME} ({pipeline_id})")

# COMMAND ----------

if RUN_PIPELINE:
    update_id = w.pipelines.start_update(pipeline_id=pipeline_id).update_id
    print(f"Started update {update_id}")
    terminal = {"COMPLETED", "FAILED", "CANCELED"}
    state = "WAITING"
    for _ in range(90):  # up to ~30 minutes
        state = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update.state.value
        print(f"  {datetime.now(timezone.utc):%H:%M:%S}  {state}")
        if state in terminal:
            break
        time.sleep(20)
    if state != "COMPLETED":
        raise RuntimeError(f"Pipeline update finished in state {state} — check the pipeline UI for details.")
    print("Pipeline update COMPLETED")
else:
    print("run_pipeline=false — skipped. Tables will not exist until the pipeline runs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verify — tables and row counts

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.{SCHEMA}"))  # noqa: F821

# COMMAND ----------

for table in ["bronze_orders", "bronze_customers_cdc", "silver_orders", "silver_customers",
              "gold_daily_revenue", "gold_customer_revenue"]:
    try:
        count = spark.sql(f"SELECT COUNT(*) AS c FROM {CATALOG}.{SCHEMA}.{table}").first().c  # noqa: F821
        print(f"{table:25s} {count:6d} rows")
    except Exception as exc:  # noqa: BLE001 - report and continue so one missing table doesn't hide the rest
        print(f"{table:25s} MISSING ({type(exc).__name__})")

# COMMAND ----------

# MAGIC %md
# MAGIC Setup complete. Now open `04_pipeline_observability`, set its `catalog` /
# MAGIC `schema` widgets to the same values you used here, and Run all — the event
# MAGIC log will have expectation metrics from the update that just finished.
