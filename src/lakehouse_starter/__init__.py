"""Shared, unit-testable business logic for the lakehouse-starter pipeline.

Everything in this package is pure PySpark — no dlt import, no Databricks
runtime dependency — so it runs under plain pytest on a laptop or in CI.
The DLT pipeline files in src/dlt_pipelines/ are thin wiring around it.
"""
