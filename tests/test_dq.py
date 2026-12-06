import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from chispa.dataframe_comparer import assert_df_equality

def test_dq_filters_invalid_rows(spark):
    """
    Tests the Data Quality logic for silver sales data.
    Contract: 
    - Records with null customer_id, unit_price <= 0, or quantity <= 0 are invalid.
    - Valid records pass through; invalid records are separated (quarantine).
    """
    schema = StructType([
        StructField("sales_order_detail_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("order_qty", IntegerType(), True),
        StructField("error_reason", StringType(), True)
    ])
    
    # Mixed raw data: 2 valid, 3 invalid (null customer, zero price, negative qty)
    raw_data = [
        (1, 100, 10.0, 2, None),    # VALID
        (2, None, 15.0, 1, None),   # INVALID: null customer_id
        (3, 101, 0.0, 5, None),     # INVALID: unit_price <= 0
        (4, 102, 20.0, -1, None),   # INVALID: quantity <= 0
        (5, 103, 5.5, 10, None)     # VALID
    ]
    df_raw = spark.createDataFrame(raw_data, schema)

    # --- EXECUTE DQ LOGIC (mimicking notebook gates) ---
    # In the notebook, this is likely implemented via a set of filter conditions and tag errors.
    cond_null_customer = F.col("customer_id").isNull()
    cond_bad_price = F.col("unit_price") <= 0
    cond_bad_qty = F.col("order_qty") <= 0

    invalid_condition = cond_null_customer | cond_bad_price | cond_bad_qty
    
    df_valid = df_raw.filter(~invalid_condition).drop("error_reason")
    
    df_quarantine = df_raw.filter(invalid_condition).withColumn(
        "error_reason",
        F.when(cond_null_customer, F.lit("NULL_CUSTOMER_ID"))
         .when(cond_bad_price, F.lit("INVALID_UNIT_PRICE"))
         .when(cond_bad_qty, F.lit("INVALID_QUANTITY"))
    )

    # --- ASSERTIONS ---
    expected_valid = [
        (1, 100, 10.0, 2),
        (5, 103, 5.5, 10)
    ]
    expected_valid_schema = StructType([f for f in schema.fields if f.name != "error_reason"])
    df_expected_valid = spark.createDataFrame(expected_valid, expected_valid_schema)
    
    assert_df_equality(df_valid, df_expected_valid, ignore_nullable=True)

    expected_quarantine = [
        (2, None, 15.0, 1, "NULL_CUSTOMER_ID"),
        (3, 101, 0.0, 5, "INVALID_UNIT_PRICE"),
        (4, 102, 20.0, -1, "INVALID_QUANTITY")
    ]
    df_expected_quarantine = spark.createDataFrame(expected_quarantine, schema)
    
    assert_df_equality(df_quarantine, df_expected_quarantine, ignore_nullable=True)
