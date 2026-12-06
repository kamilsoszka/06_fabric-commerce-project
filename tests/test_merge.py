import pytest
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from chispa.dataframe_comparer import assert_df_equality

def test_merge_is_idempotent(spark, base_test_path):
    """
    Tests the idempotency of the MERGE logic (used in fact_sales and dim_customer).
    Simulates:
    1. Initial load.
    2. Upsert of same data + 1 new record.
    3. Upsert of exact same data again (should not duplicate).
    """
    table_path = f"{base_test_path}/dim_customer_merge"
    table_name = "dim_customer_merge_test"
    
    # 1. Initial Load Mock Data
    initial_data = [
        (1, "Alice", "alice@example.com")
    ]
    cols = ["customer_id", "customer_name", "email"]
    df_init = spark.createDataFrame(initial_data, cols)
    
    df_init.write.format("delta").mode("overwrite").save(table_path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{table_path}'")
    
    # 2. Incoming Data (Update for customer 1, Insert for customer 2)
    incoming_data = [
        (1, "Alice Updated", "alice@example.com"),
        (2, "Bob", "bob@example.com")
    ]
    df_incoming = spark.createDataFrame(incoming_data, cols)
    
    # --- EXECUTE MERGE (First Time) ---
    DeltaTable.forName(spark, table_name).alias("t") \
        .merge(df_incoming.alias("s"), "t.customer_id = s.customer_id") \
        .whenMatchedUpdateAll() \
        .whenNotMatchedInsertAll() \
        .execute()
        
    # --- EXECUTE MERGE (Second Time - Idempotency Check) ---
    # Re-running the same incoming data should result in the exact same state
    DeltaTable.forName(spark, table_name).alias("t") \
        .merge(df_incoming.alias("s"), "t.customer_id = s.customer_id") \
        .whenMatchedUpdateAll() \
        .whenNotMatchedInsertAll() \
        .execute()

    # --- ASSERTIONS ---
    final_df = spark.table(table_name).orderBy("customer_id")
    
    expected_data = [
        (1, "Alice Updated", "alice@example.com"),
        (2, "Bob", "bob@example.com")
    ]
    df_expected = spark.createDataFrame(expected_data, cols).orderBy("customer_id")
    
    # Check that data is correct and there are NO duplicates (row count == 2)
    assert_df_equality(final_df, df_expected, ignore_nullable=True)
    assert final_df.count() == 2, "MERGE operation is not idempotent - duplicates found!"
    
    # Cleanup
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
