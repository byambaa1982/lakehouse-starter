# Contributing

Thanks for helping make `lakehouse-starter` a more useful Databricks reference project.

## Good contributions

- Fixes for bundle deployment, pipeline behavior, or local development
- Focused examples of production lakehouse patterns
- Tests for transformation and data-quality edge cases
- Documentation that removes setup friction or clarifies tradeoffs

Please open an issue before starting a large feature or changing the architecture. Small fixes can go directly to a pull request.

## Local checks

Python 3.10–3.12 and Java 17 are required for the local PySpark tests. Python
3.13 is excluded because `pyspark<4` publishes no wheel for it; on 3.13 the
Spark workers crash with `SocketException: Connection reset`. Also make sure no
stale `SPARK_HOME` is set — PySpark prefers it over its bundled Spark.

```bash
pip install -e ".[dev]"
ruff check .
pytest
```

Changes to bundle resources should also be validated against a Databricks workspace:

```bash
databricks bundle validate -t dev
```

## Design rules

- Keep DLT pipeline files limited to table declarations, expectations, and CDC wiring.
- Put reusable DataFrame transformations in `src/lakehouse_starter/transforms.py`.
- Add or update local tests for every behavior change.
- Keep the sample project deployable with the documented four-command quickstart.
- Do not include workspace URLs, tokens, customer data, or organization-specific principals.

## Pull requests

Describe the user-visible outcome, note any Databricks runtime assumptions, and include the validation commands you ran. Keep each pull request focused on one concern so it remains useful as a learning reference.