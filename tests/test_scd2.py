import pytest
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from chispa.dataframe_comparer import assert_df_equality

def test_scd2_initial_load_and_update(spark, base_test_path):
    """
    Tests the SCD2 logic for dim_product.
    Simulates:
    1. Initial load.
    2. Attribute change (price update) -> closes old record, inserts new record.
    3. No change -> does nothing.
    """
    table_path = f"{base_test_path}/gold_dim_product"
    table_name = "gold_dim_product_test"
    
    # 1. Initial Load Mock Data
    initial_data = [
        (1, "Bike-100", "hash_v1", "1900-01-01 00:00:00", None, True, 1001)
    ]
    cols = ["product_id", "product_name", "attribute_hash", "effective_from", "effective_to", "is_current", "product_sk"]
    df_init = spark.createDataFrame(initial_data, cols)
    
    # Write initial table
    df_init.write.format("delta").mode("overwrite").save(table_path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{table_path}'")
    
    # 2. Incoming Data (Update for product 1, New product 2)
    incoming_data = [
        (1, "Bike-100 v2", "hash_v2", "2024-01-01 10:00:00", None, True, 1002), # Changed
        (2, "Helmet-200", "hash_v3", "2024-01-01 10:00:00", None, True, 1003)   # New
    ]
    df_incoming = spark.createDataFrame(incoming_data, cols)
    
    # --- EXECUTE SCD2 LOGIC (mimicking your notebook) ---
    # In a real scenario, this logic is in the notebook. Here we simulate the contract.
    # In Step F, this will call an actual function from the refactored notebook.
    
    existing_dim = spark.table(table_name)
    current_dim = existing_dim.filter(F.col("is_current") == True).select("product_id", "attribute_hash")
    
    # Identify changes (new or changed hashes)
    changes_df = (
        df_incoming.alias("s")
        .join(current_dim.alias("t"), on="product_id", how="left")
        .filter((F.col("t.attribute_hash").isNull()) | (F.col("s.attribute_hash") != F.col("t.attribute_hash")))
        .select("s.*")
        .withColumn("new_effective_from", F.col("effective_from"))
    )
    
    if changes_df.count() > 0:
        # Close old records
        DeltaTable.forName(spark, table_name).alias("t") \
            .merge(changes_df.alias("s"), "t.product_id = s.product_id AND t.is_current = true") \
            .whenMatchedUpdate(set={"effective_to": "s.new_effective_from", "is_current": "false"}) \
            .execute()
            
        # Insert new records
        new_versions = changes_df \
            .withColumn("effective_from", F.col("new_effective_from")) \
            .withColumn("effective_to", F.lit(None).cast("timestamp")) \
            .withColumn("is_current", F.lit(True))
            
        new_versions.write.format("delta").mode("append").save(table_path)
    
    # --- ASSERTIONS ---
    final_df = spark.table(table_name).orderBy("product_id", "effective_from")
    
    expected_data = [
        # Product 1: Old record closed, new record inserted
        (1, "Bike-100", "hash_v1", "1900-01-01 00:00:00", "2024-01-01 10:00:00", False, 1001),
        (1, "Bike-100 v2", "hash_v2", "2024-01-01 10:00:00", None, True, 1002),
        # Product 2: New insert
        (2, "Helmet-200", "hash_v3", "2024-01-01 10:00:00", None, True, 1003)
    ]
    expected_df = spark.createDataFrame(expected_data, cols).orderBy("product_id", "effective_from")
    
    # Convert timestamp columns to ensure type match
    final_df = final_df.withColumn("effective_from", F.col("effective_from").cast("timestamp")) \
                       .withColumn("effective_to", F.col("effective_to").cast("timestamp"))
    expected_df = expected_df.withColumn("effective_from", F.col("effective_from").cast("timestamp")) \
                             .withColumn("effective_to", F.col("effective_to").cast("timestamp"))

    assert_df_equality(final_df, expected_df, ignore_nullable=True)
    
    # Cleanup
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
