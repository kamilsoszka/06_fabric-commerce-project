import pytest
from datetime import datetime
from decimal import Decimal
from pyspark.sql import functions as F
from chispa.dataframe_comparer import assert_df_equality
from src.transformations import upsert_scd2_dim_product

def test_scd2_initial_load_and_update(spark, base_test_path):
    """
    Tests the actual SCD2 logic imported from src/transformations.py.
    """
    table_path = f"{base_test_path}/gold_dim_product"
    table_name = "dim_product_test_table"
    
    incoming_schema = """
        product_id INT,
        product_name STRING,
        product_number STRING,
        product_color STRING,
        product_category_id INT,
        product_category_name STRING,
        standard_cost DECIMAL(18,4),
        list_price DECIMAL(18,4),
        source_modified_at TIMESTAMP,
        attribute_hash STRING
    """
    
    dt_1900 = datetime(1900, 1, 1, 0, 0, 0)
    dt_2024 = datetime(2024, 1, 1, 10, 0, 0)
    
    # Inicjalizacja pustej tabeli
    init_data = [(
        1, "Bike-100", "P-100", "Red", 1, "Bikes", 
        Decimal("10.0"), Decimal("20.0"), dt_1900, "hash_v1"
    )]
    df_init = spark.createDataFrame(init_data, schema=incoming_schema)
    
    # Wywołanie funkcji w trybie "full" (żeby utworzyła tabelę)
    upsert_scd2_dim_product(
        spark=spark,
        dim_product_incoming=df_init,
        run_mode_norm="full",
        target_table=table_name,
        table_exists_func=lambda t: spark.catalog.tableExists(t),
        log_dq_func=lambda *args, **kwargs: None,
        fail_critical_func=lambda *args, **kwargs: pytest.fail(f"fail_critical: {args}")
    )
    
    # Przygotowanie danych przyrostowych
    incoming_data = [
        (
            1, "Bike-100 v2", "P-100", "Red", 1, "Bikes", 
            Decimal("10.0"), Decimal("25.0"), dt_2024, "hash_v2"
        ),
        (
            2, "Helmet-200", "P-200", "Blue", 2, "Helmets", 
            Decimal("5.0"), Decimal("15.0"), dt_2024, "hash_v3"
        )
    ]
    df_incoming = spark.createDataFrame(incoming_data, schema=incoming_schema)
    
    # --- EXECUTE ACTUAL FUNCTION ---
    scd2_changes = upsert_scd2_dim_product(
        spark=spark,
        dim_product_incoming=df_incoming,
        run_mode_norm="incremental",
        target_table=table_name,
        table_exists_func=lambda t: spark.catalog.tableExists(t),
        log_dq_func=lambda *args, **kwargs: None,
        fail_critical_func=lambda *args, **kwargs: pytest.fail(f"fail_critical: {args}")
    )
    
    # --- ASSERTIONS ---
    final_df = spark.table(table_name).orderBy("product_id", "effective_from")
    
    final_schema = """
        product_sk BIGINT,
        product_id INT,
        product_name STRING,
        product_number STRING,
        product_color STRING,
        product_category_id INT,
        product_category_name STRING,
        standard_cost DECIMAL(18,4),
        list_price DECIMAL(18,4),
        attribute_hash STRING,
        effective_from TIMESTAMP,
        effective_to TIMESTAMP,
        is_current BOOLEAN
    """
    
    expected_data = [
        # Product 1: Old closed
        (
            1, 1, "Bike-100", "P-100", "Red", 1, "Bikes", 
            Decimal("10.0"), Decimal("20.0"), "hash_v1", dt_1900, dt_2024, False
        ),
        # Product 1: New active
        (
            2, 1, "Bike-100 v2", "P-100", "Red", 1, "Bikes", 
            Decimal("10.0"), Decimal("25.0"), "hash_v2", dt_2024, datetime(9999, 12, 31, 23, 59, 59), True
        ),
        # Product 2: New active
        (
            3, 2, "Helmet-200", "P-200", "Blue", 2, "Helmets", 
            Decimal("5.0"), Decimal("15.0"), "hash_v3", dt_2024, datetime(9999, 12, 31, 23, 59, 59), True
        )
    ]
    
    expected_df = spark.createDataFrame(expected_data, schema=final_schema).orderBy("product_id", "effective_from")

    assert scd2_changes == 2, f"Expected 2 changes, got {scd2_changes}"
    assert_df_equality(final_df, expected_df, ignore_nullable=True)
    
    # Cleanup
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
