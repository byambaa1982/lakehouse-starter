# Databricks notebook source
"""Seed the raw landing volume with a fresh batch of realistic sample data.

Runs as the first task of lakehouse_job. Each run appends:
  - a JSONL file of new orders            -> <raw_path>/orders/
  - a JSONL file of customer CDC events   -> <raw_path>/customers_cdc/

Auto Loader in the bronze layer picks up only the new files, and the CDC
events include INSERTs, UPDATEs, and the occasional DELETE so the SCD Type 2
customer dimension visibly accrues history run over run.

Unity Catalog volumes are FUSE-mounted, so plain Python file IO is enough —
no Spark needed to land files.
"""

import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

dbutils.widgets.text("raw_path", "/Volumes/main/lakehouse_starter/raw")  # noqa: F821
RAW_PATH = dbutils.widgets.get("raw_path")  # noqa: F821

RNG = random.Random()  # fresh entropy per run so batches differ

FIRST_NAMES = ["Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Quinn"]
LAST_NAMES = ["Chen", "Garcia", "Smith", "Patel", "Kim", "Nguyen", "Lopez", "Johnson"]
TIERS = ["free", "plus", "enterprise"]
STATUSES = ["pending", "paid", "shipped", "completed", "completed", "completed", "cancelled"]

# A stable pool of customer ids so UPDATE/DELETE events hit customers that
# earlier runs INSERTed.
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
    rows = []
    for _ in range(n):
        rows.append(
            {
                "order_id": uuid.uuid4().hex,
                "customer_id": RNG.choice(CUSTOMER_POOL),
                "order_ts": (now - timedelta(minutes=RNG.randint(0, 1440))).isoformat(),
                "amount": round(RNG.uniform(5, 500), 2),
                "currency": "USD",
                "status": RNG.choice(STATUSES),
            }
        )
    # A few deliberately bad rows so the silver expectations have work to do.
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

    # Always update the README example customer so a second run visibly
    # demonstrates SCD Type 2 history.
    rows = [_customer_event("C0001", "UPDATE")]
    time.sleep(0.001)
    for _ in range(n - 1):
        op = RNG.choices(["UPDATE", "DELETE"], weights=[9, 1])[0]
        # time.time_ns keeps sequence_by strictly increasing within a batch
        rows.append(_customer_event(RNG.choice(CUSTOMER_POOL), op))
        time.sleep(0.001)
    return rows


orders_file = _write_jsonl(f"{RAW_PATH}/orders", make_orders(RNG.randint(80, 150)))
cdc_directory = f"{RAW_PATH}/customers_cdc"
initial_load = not any(Path(cdc_directory).glob("*.json"))
cdc_file = _write_jsonl(cdc_directory, make_customer_events(RNG.randint(20, 40), initial_load))

print(f"Wrote orders batch:        {orders_file}")
print(f"Wrote customer CDC batch:  {cdc_file}")
