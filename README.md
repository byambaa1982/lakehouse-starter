# 🏗️ lakehouse-starter — a production-grade Databricks Asset Bundles template

[![CI](https://github.com/byambaa1982/lakehouse-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/byambaa1982/lakehouse-starter/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-teal.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)

**Start your next Databricks project the way a certified professional structures one.**
A complete, deployable [Databricks Asset Bundles](https://docs.databricks.com/dev-tools/bundles/) template with a Lakeflow Declarative Pipeline (Delta Live Tables) medallion architecture, CDC → SCD Type 2, unit-testable PySpark, Unity Catalog governance as code, and GitHub Actions CI/CD.

`databricks bundle deploy` and you have a working end-to-end lakehouse — sample data generator included.

```
┌─────────────┐   Auto Loader   ┌──────────────────┐   expectations   ┌─────────────────────┐
│  raw volume │ ──────────────▶ │  bronze_orders    │ ───────────────▶ │  silver_orders (CDF) │──┐
│  (JSON)     │                 │  bronze_customers │                  │  silver_customers    │  │
└─────────────┘                 │  _cdc             │  apply_changes   │  (SCD Type 2)        │  │
      ▲                         └──────────────────┘  ───────────────▶ └─────────────────────┘  │
      │ seed_sample_data job                                                     │              │
      │ (generates orders +                                            ┌─────────▼──────────────▼─┐
      │  CDC events each run)                                          │  gold_daily_revenue       │
      └──────────────────────                                          │  gold_customer_revenue    │
                                                                       └───────────────────────────┘
```

## Why this template

Most Databricks examples show a notebook. Production teams need answers to harder questions:

| Question | This template's answer |
|---|---|
| How do I structure a Databricks project? | Asset Bundle: `databricks.yml` + `resources/` + `src/` + `tests/` |
| How do I unit-test pipeline logic **without a cluster**? | Business logic is pure PySpark in [`src/lakehouse_starter/`](src/lakehouse_starter/transforms.py), tested with plain `pytest` — [see the tests](tests/test_transforms.py) |
| How do I handle CDC / slowly changing dimensions? | `apply_changes()` builds an SCD Type 2 dimension from a raw CDC event feed — [see silver](src/dlt_pipelines/02_silver.py) |
| How do I enforce data quality? | DLT expectations, defined **once** and unit-tested locally with the same predicates |
| Where do grants and schemas live? | In the bundle — [governance as code](resources/governance.yml), reviewed in PRs like everything else |
| How do dev and prod stay separate? | Bundle targets: `dev` (sandboxed, paused schedules) and `prod` (shared path, service principal) |
| How does it deploy? | GitHub Actions: [CI](.github/workflows/ci.yml) on every PR, [deploy](.github/workflows/deploy.yml) on merge |

## Quickstart (10 minutes)

**Prereqs:** a Databricks workspace with Unity Catalog and serverless enabled, and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.230+.

```bash
# 1. Get the code (or click "Use this template" on GitHub)
git clone https://github.com/byambaa1982/lakehouse-starter.git
cd lakehouse-starter

# 2. Authenticate
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# 3. Deploy to your sandboxed dev environment
databricks bundle deploy -t dev

# 4. Run it: seeds sample data, then refreshes the pipeline
databricks bundle run lakehouse_job -t dev
```

Then open **Catalog Explorer → `main.lakehouse_starter`** (dev mode prefixes names with your username) and query:

```sql
SELECT * FROM gold_daily_revenue ORDER BY order_date DESC;
SELECT * FROM silver_customers WHERE customer_id = 'C0001' ORDER BY __START_AT;  -- full SCD2 history
```

Run the job again — Auto Loader ingests only the new files, and the customer dimension accrues history.

> Using a different catalog? `databricks bundle deploy -t dev --var="catalog=my_catalog"`

## Local development — no cluster required

```bash
pip install -e ".[dev]"
pytest        # unit tests on local PySpark
ruff check .  # lint
```

The rule that makes this possible: **pipeline files declare tables; the transforms library does the work.**
[`src/dlt_pipelines/`](src/dlt_pipelines/) contains only `@dlt.table` declarations, expectations, and CDC wiring. Every join, aggregation, and cleaning rule lives in [`src/lakehouse_starter/transforms.py`](src/lakehouse_starter/transforms.py) as `DataFrame -> DataFrame` functions — so tests run in seconds on a laptop, and CI never needs a Databricks token.

Even the data-quality rules are shared: the same `ORDER_EXPECTATIONS` dict is enforced by DLT at runtime **and** [exercised by pytest](tests/test_transforms.py) locally.

## Project structure

```
├── databricks.yml              # bundle definition, variables, dev/prod targets
├── resources/
│   ├── governance.yml          # UC schema + raw volume + grants, as code
│   ├── pipeline.yml            # the DLT pipeline (serverless)
│   └── job.yml                 # daily job: seed data → refresh pipeline
├── src/
│   ├── dlt_pipelines/          # thin table declarations (bronze/silver/gold)
│   ├── jobs/                   # the sample-data seeder notebook
│   └── lakehouse_starter/      # pure, unit-testable transformation library
├── tests/                      # pytest + local PySpark (no cluster)
└── .github/workflows/          # ci.yml (test+lint), deploy.yml (bundle deploy)
```

## What's demonstrated

- **Medallion architecture** — bronze (raw + lineage columns) → silver (validated, typed) → gold (business aggregates)
- **Auto Loader** incremental ingestion from a Unity Catalog volume
- **CDC → SCD Type 2** with `apply_changes()`: INSERT/UPDATE/DELETE events become a queryable dimension with full history
- **Change Data Feed** enabled on `silver_orders` so downstream consumers can read increments
- **DLT expectations** with `expect_all_or_drop`, unit-tested locally
- **Unity Catalog governance as code** — schema, volume, and grants in `resources/`
- **Dev/prod separation** via bundle targets and development mode
- **CI/CD** — lint + tests on PR (works on forks with zero secrets), bundle deploy on merge

## CI/CD setup (optional, for your fork)

Unit tests and lint run on every PR with no configuration. To enable `bundle validate` and automated deploys, add to your repo settings:

| Type | Name | Value |
|---|---|---|
| Variable | `DATABRICKS_HOST` | `https://<your-workspace>.cloud.databricks.com` |
| Secret | `DATABRICKS_TOKEN` | a PAT — use a service principal token for prod |

## Extending it

1. **Swap the sample domain for yours** — replace the seeder with your real sources; the bronze layer only needs a path change.
2. **Add a table** — declare it in `src/dlt_pipelines/`, put its logic in `transforms.py`, write the test first.
3. **Add an environment** — copy the `prod` target in `databricks.yml` (e.g. `staging`), CI/CD picks it up with `-t staging`.

## FAQ

**Does this cost money to run?** The pipeline and job are serverless; a dev run of the sample data costs cents. Tear everything down with `databricks bundle destroy -t dev`.

**DLT or Lakeflow?** Databricks renamed Delta Live Tables to *Lakeflow Declarative Pipelines* in 2025. Same product; `import dlt` still works and is what this template uses.

**Why not notebooks?** Notebooks are great for exploration and terrible for review, testing, and reuse. Bundles + plain Python files give you diffs, tests, and CI like any other software project.

## About the author

Built by **[Byamba Enkhbat](https://github.com/byambaa1982)** — Databricks Certified Data Engineer
([Associate](https://credentials.databricks.com/056070f5-1581-4e24-8996-82b1f1e23b20#acc.3C6pjHkb) ·
[Professional](https://credentials.databricks.com/d9114e66-f556-4da1-a383-fc65cb512027#acc.8lQgipFn)),
building Lakehouse pipelines in production since 2018.

Need help with Databricks, data pipelines, or AI automation? **[Work with me →](https://datalogichub.com/work-with-me)**

---

⭐ If this template saved you setup time, a star helps others find it.
