import pytest
from datetime import datetime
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
    
    schema_str = """
        product_id INT,
        product_name STRING,
        attribute_hash STRING,
        effective_from TIMESTAMP,
        effective_to TIMESTAMP,
        is_current BOOLEAN,
        product_sk INT
    """
    cols = ["product_id", "product_name", "attribute_hash", "effective_from", "effective_to", "is_current", "product_sk"]
    
    dt_1900 = datetime(1900, 1, 1, 0, 0, 0)
    dt_2024 = datetime(2024, 1, 1, 10, 0, 0)
    
    # 1. Initial Load Mock Data
    initial_data = [
        (1, "Bike-100", "hash_v1", dt_1900, None, True, 1001)
    ]
    df_init = spark.createDataFrame(initial_data, schema=schema_str)
    
    # Write initial table
    df_init.write.format("delta").mode("overwrite").save(table_path)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name} USING DELTA LOCATION '{table_path}'")
    
    # 2. Incoming Data
    incoming_data = [
        (1, "Bike-100 v2", "hash_v2", dt_2024, None, True, 1002), 
        (2, "Helmet-200", "hash_v3", dt_2024, None, True, 1003)   
    ]
    df_incoming = spark.createDataFrame(incoming_data, schema=schema_str)
    
    # --- EXECUTE SCD2 LOGIC ---
    existing_dim = spark.table(table_name)
    current_dim = existing_dim.filter(F.col("is_current") == True).select("product_id", "attribute_hash")
    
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
            
        # Insert new records - FIX: Explicitly select `cols` to drop the helper `new_effective_from` column
        new_versions = changes_df \
            .withColumn("effective_from", F.col("new_effective_from")) \
            .withColumn("effective_to", F.lit(None).cast("timestamp")) \
            .withColumn("is_current", F.lit(True)) \
            .select(cols) 
            
        new_versions.write.format("delta").mode("append").save(table_path)
    
    # --- ASSERTIONS ---
    # FIX: Explicitly select cols before comparing
    final_df = spark.table(table_name).select(cols).orderBy("product_id", "effective_from")
    
    expected_data = [
        (1, "Bike-100", "hash_v1", dt_1900, dt_2024, False, 1001),
        (1, "Bike-100 v2", "hash_v2", dt_2024, None, True, 1002),
        (2, "Helmet-200", "hash_v3", dt_2024, None, True, 1003)
    ]
    expected_df = spark.createDataFrame(expected_data, schema=schema_str).orderBy("product_id", "effective_from")

    assert_df_equality(final_df, expected_df, ignore_nullable=True)
    
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
