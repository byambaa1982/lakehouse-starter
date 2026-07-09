import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Local SparkSession — no Databricks, no cloud, just pip-installed pyspark."""
    session = (
        SparkSession.builder.master("local[2]")
        .appName("lakehouse-starter-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
