import pytest
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

@pytest.fixture(scope="session")
def spark():
    """
    Creates a local Spark session configured with Delta Lake extensions.
    Used for unit testing transformations (MERGE, SCD2, etc.) without Fabric.
    """
    builder = (
        SparkSession.builder.appName("fabric-commerce-tests")
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    )
    
    # configure_spark_with_delta_pip ensures Delta JARs are available locally
    spark_session = configure_spark_with_delta_pip(builder).getOrCreate()
    spark_session.sparkContext.setLogLevel("WARN")
    
    yield spark_session
    
    spark_session.stop()

@pytest.fixture(scope="session")
def base_test_path(tmp_path_factory):
    """
    Provides a temporary directory for Delta tables during the test session.
    """
    return str(tmp_path_factory.mktemp("delta_tables"))
