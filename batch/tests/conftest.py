import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """One small local Spark session for all tests (no cluster, no Azure)."""
    session = (SparkSession.builder
               .master("local[1]")
               .appName("finacle-silver-tests")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.ansi.enabled", "true")       # same strictness as Databricks
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .getOrCreate())
    yield session
    session.stop()
