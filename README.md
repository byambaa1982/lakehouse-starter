# 🏗️ lakehouse-starter

[![CI](https://github.com/byambaa1982/lakehouse-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/byambaa1982/lakehouse-starter/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-teal.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)

**A deployable [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/) for learning and starting production lakehouse projects.**  
Medallion architecture · CDC → SCD Type 2 · locally tested PySpark · Unity Catalog governance as code · GitHub Actions CI/CD.

Deploy it, run it, and query a working serverless lakehouse in four commands. No sample dataset or notebook imports required.

## What you get

- A **runnable reference architecture**, not disconnected snippets: one job lands realistic JSON events and refreshes the full pipeline.
- A **repeatable CDC demo**: the first run creates 100 customers; later runs produce updates and deletes so SCD Type 2 history is immediately visible.
- A **local development loop**: transformation tests run with plain `pytest` and PySpark, without a workspace or Databricks token.
- A **deployment baseline**: dev/prod targets, serverless resources, Unity Catalog objects, grants examples, and opt-in GitHub Actions deployment.

## Architecture

```mermaid
flowchart LR
    seed["🌱 seed_sample_data\n(orders + CDC events)"]

    subgraph RAW ["📂 Raw Volume"]
        rv[/"JSON files"/]
    end

    subgraph BRONZE ["🥉 Bronze"]
        b1[bronze_orders]
        b2[bronze_customers_cdc]
    end

    subgraph SILVER ["🥈 Silver"]
        s1["silver_orders (CDF)"]
        s2["silver_customers\n(SCD Type 2)"]
    end

    subgraph GOLD ["🥇 Gold"]
        g1[gold_daily_revenue]
        g2[gold_customer_revenue]
    end

    seed -->|each run| rv
    rv -->|Auto Loader| b1
    rv -->|Auto Loader| b2
    b1 -->|expectations| s1
    b2 -->|apply_changes| s2
    s1 --> g1
    s1 --> g2
    s2 --> g1
    s2 --> g2
```

| Layer | Tables | Key technique |
|-------|--------|---------------|
| **Bronze** | `bronze_orders`, `bronze_customers_cdc` | Auto Loader — incremental ingest from UC volume |
| **Silver** | `silver_orders` (CDF), `silver_customers` | DLT expectations · `apply_changes()` SCD Type 2 |
| **Gold** | `gold_daily_revenue`, `gold_customer_revenue` | Pre-aggregated business metrics |

## Why this template

Most Databricks examples show a notebook. Production teams need answers to harder questions:

| Question | Answer |
|---|---|
| How do I structure a Databricks project? | Asset Bundle: `databricks.yml` + `resources/` + `src/` + `tests/` |
| How do I unit-test pipeline logic **without a cluster**? | Business logic is pure PySpark in [`src/lakehouse_starter/transforms.py`](src/lakehouse_starter/transforms.py), tested with plain `pytest` — [see the tests](tests/test_transforms.py) |
| How do I handle CDC / slowly changing dimensions? | `apply_changes()` builds an SCD Type 2 dimension from a raw CDC feed — [see silver](src/dlt_pipelines/02_silver.py) |
| How do I enforce data quality? | DLT expectations defined **once** and unit-tested locally with the same predicates |
| Where do grants and schemas live? | In the bundle — [governance as code](resources/governance.yml), reviewed in PRs like everything else |
| How do dev and prod stay separate? | Bundle targets: `dev` (sandboxed, paused schedules) and `prod` (shared path, service principal) |
| How does it deploy? | GitHub Actions: [CI](.github/workflows/ci.yml) on every PR, [deploy](.github/workflows/deploy.yml) on merge |

## Quickstart

**Prereqs:** a Databricks workspace with Unity Catalog and serverless enabled, an existing catalog to deploy into (bundles create schemas and volumes, but not catalogs), and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) v0.230+.

```bash
# 1. Clone (or click "Use this template" on GitHub)
git clone https://github.com/byambaa1982/lakehouse-starter.git
cd lakehouse-starter

# 2. Authenticate
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# 3. Deploy to a sandboxed dev environment
databricks bundle deploy -t dev

# 4. Run: seeds sample data, then refreshes the pipeline
databricks bundle run lakehouse_job -t dev

# 5. Optional: walk the result layer by layer in notebooks
databricks bundle run lakehouse_demo_job -t dev
```

`dev` deploys into `${catalog}.dev_<your-username>_lakehouse_starter` — development
mode sandboxes the schema so several people can deploy the same bundle into one
catalog. `databricks bundle summary -t dev` prints the exact names and links.

Open **Catalog Explorer** at that schema and query:

```sql
SELECT * FROM gold_daily_revenue ORDER BY order_date DESC;
SELECT * FROM gold_customer_revenue ORDER BY lifetime_value DESC LIMIT 10;
```

Run the job a second time, then inspect the guaranteed demo customer to see SCD Type 2 history:

```sql
SELECT customer_id, name, tier, __START_AT, __END_AT
FROM silver_customers
WHERE customer_id = 'C0001'
ORDER BY __START_AT;
```

Auto Loader ingests only the new files; `C0001` receives an update and retains both versions.

> Using a different catalog? `databricks bundle deploy -t dev --var="catalog=my_catalog"`
> The defaults are `dev_catalog` for `dev` and `prod_catalog` for `prod`.

**No CLI handy?** Import [`notebooks/00_setup.py`](notebooks/00_setup.py) into your
workspace and run it — it creates the catalog/schema/volume, seeds sample data,
and creates and runs the pipeline for you, idempotently.

### The notebooks

`notebooks/` is a guided tour of what the pipeline built — every notebook reads
the **real Unity Catalog tables**, never a hand-written sample:

| Notebook | Shows |
|---|---|
| `00_setup` | One-click environment: creates the catalog/schema/volume, seeds a sample batch, and creates + runs the pipeline via the SDK — for exploring the demos **without the CLI or a bundle deploy** |
| `01_bronze_demo` | Which files Auto Loader consumed, lineage columns, the raw quality problems bronze preserves |
| `02_silver_demo` | `transforms` re-run on real bronze rows, which rows each expectation drops, SCD Type 2 history |
| `03_gold_demo` | Aggregates recomputed from silver and **reconciled** against the published `gold_*` tables |
| `04_pipeline_observability` | Expectation pass/fail counts and update outcomes from the DLT event log |
| `transforms_demo` | The transform library step by step, on rows sampled from `bronze_orders` |

`lakehouse_demo_job` runs them in order and passes the deployed catalog/schema in.
Running one by hand needs no setup either: leave the `schema` widget **blank** and
each notebook finds the schema by looking up which one holds the medallion tables.
That matters because `dev` deployments are prefixed (`dev_<user>_lakehouse_starter`)
— a hardcoded default would send you to a schema that doesn't exist. Set the widget
explicitly only when several deployments share one catalog.

## Local development — no cluster required

```bash
pip install -e ".[dev]"
pytest        # unit tests on local PySpark
ruff check .  # lint
```

Use **Python 3.10–3.12** and a JDK 17: PySpark 3.5 has no Python 3.13 build, and
on 3.13 its workers die with `SocketException: Connection reset`. If a stale
`SPARK_HOME` points at an old Spark install, unset it — PySpark prefers it over
the pip-installed copy.

**The rule that makes this possible:** pipeline files declare tables; the transforms library does the work.  
[`src/dlt_pipelines/`](src/dlt_pipelines/) contains only `@dlt.table` declarations, expectations, and CDC wiring. Every join, aggregation, and cleaning rule lives in [`src/lakehouse_starter/transforms.py`](src/lakehouse_starter/transforms.py) as `DataFrame → DataFrame` functions — tests run in seconds on a laptop, CI never needs a Databricks token.

> **How pipeline files find the library:** the DLT runtime executes pipeline
> source as notebook cells, so `__file__` is not defined there. The bundle
> passes the workspace repo root in as the `source_path` pipeline configuration
> value ([`resources/pipeline.yml`](resources/pipeline.yml)), and the silver/gold
> files add `<source_path>/src` to `sys.path` before importing `lakehouse_starter`.

The same `ORDER_EXPECTATIONS` dict is enforced by DLT at runtime **and** [exercised by pytest](tests/test_transforms.py) locally — data-quality rules as a single source of truth.

## Project structure

```
├── databricks.yml              # bundle definition, variables, dev/prod targets
├── resources/
│   ├── governance.yml          # UC schema + raw volume + grants, as code
│   ├── pipeline.yml            # the DLT pipeline (serverless)
│   ├── job.yml                 # daily job: seed data → refresh pipeline
│   └── demo_job.yml            # on-demand job: run the walkthrough notebooks
├── notebooks/                  # guided tour, reading the real UC tables
├── src/
│   ├── dlt_pipelines/          # thin table declarations (bronze / silver / gold)
│   ├── jobs/                   # sample-data seeder
│   └── lakehouse_starter/      # pure, unit-testable transformation library
├── tests/                      # pytest + local PySpark (no cluster)
└── .github/workflows/          # ci.yml (test + lint), deploy.yml (bundle deploy)
```

## What's demonstrated

- **Medallion architecture** — bronze (raw + lineage) → silver (validated, typed) → gold (business aggregates)
- **Auto Loader** incremental ingestion from a Unity Catalog volume
- **CDC → SCD Type 2** with `apply_changes()`: INSERT/UPDATE/DELETE events become a queryable dimension with full history
- **Change Data Feed** on `silver_orders` so downstream consumers read only increments
- **DLT expectations** with `expect_all_or_drop`, unit-tested locally
- **Unity Catalog governance as code** — schema, volume, and grants in `resources/`
- **Dev/prod separation** via bundle targets and development mode
- **CI/CD** — lint + tests on every PR (works on forks, zero secrets required), bundle deploy on merge

## CI/CD setup

Unit tests and lint run on every PR with no configuration. To enable `bundle validate` and automated deploys, add to your repo settings:

| Type | Name | Value |
|---|---|---|
| Variable | `DATABRICKS_HOST` | `https://<your-workspace>.cloud.databricks.com` |
| Secret | `DATABRICKS_TOKEN` | a PAT — use a service principal token for prod |

## Extending it

1. **Swap the domain** — replace the seeder with your real sources; the bronze layer only needs a path change.
2. **Add a table** — declare it in `src/dlt_pipelines/`, put its logic in `transforms.py`, write the test first.
3. **Add an environment** — copy the `prod` target in `databricks.yml` (e.g. `staging`), CI/CD picks it up with `-t staging`.

## Contributing

Issues and focused pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, design rules, and the checks expected before review.

## FAQ

**Does this cost money to run?**  
The pipeline and job are serverless; a dev run costs cents. Tear everything down with `databricks bundle destroy -t dev`.

**DLT or Lakeflow?**  
Databricks renamed Delta Live Tables to *Lakeflow Declarative Pipelines* in 2025. Same product; `import dlt` still works and is what this template uses.

**Why not notebooks?**  
Notebooks are great for exploration and difficult to review, test, and reuse. Bundles + plain Python files give you diffs, tests, and CI like any other software project.

## About the author

Built by **[Byamba Enkhbat](https://github.com/byambaa1982)** — Databricks Certified Data Engineer
([Associate](https://credentials.databricks.com/056070f5-1581-4e24-8996-82b1f1e23b20#acc.3C6pjHkb) ·
[Professional](https://credentials.databricks.com/d9114e66-f556-4da1-a383-fc65cb512027#acc.8lQgipFn)),
building Lakehouse pipelines in production since 2018.

Need help with Databricks, data pipelines, or AI automation? **[Work with me →](https://datalogichub.com/work-with-me)**

---

⭐ If this template saved you setup time, a star helps others find it.
