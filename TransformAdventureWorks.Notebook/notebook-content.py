# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf",
# META       "default_lakehouse_name": "CommerceLakehouse",
# META       "default_lakehouse_workspace_id": "8f884394-33ba-4d62-bed2-a3f3e69c2dc0",
# META       "known_lakehouses": [
# META         {
# META           "id": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

run_mode = "incremental"
execution_id = ""
max_quarantine_pct = 5.0
vacuum_retention_hours = 168
drop_legacy_dax = False

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fabric notebook source

# METADATA ********************
# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf",
# META       "default_lakehouse_name": "CommerceLakehouse",
# META       "default_lakehouse_workspace_id": "8f884394-33ba-4d62-bed2-a3f3e69c2dc0",
# META       "known_lakehouses": [
# META         {
# META           "id": "d99dfe8a-81cb-4e39-9c51-28f1a1120ecf"
# META         }
# META       ]
# META     }
# META   }
# META }
# METADATA ********************

# PARAMETERS CELL ********************
run_mode = "incremental"
execution_id = ""
max_quarantine_pct = 5.0
vacuum_retention_hours = 168
drop_legacy_dax = False

# CELL ********************
import json
import uuid
from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Enable V-Order and optimized Delta writes for Direct Lake performance
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")
spark.conf.set("spark.microsoft.delta.optimizeWrite.enabled", "true")

run_id = execution_id.strip() if isinstance(execution_id, str) and execution_id.strip() else str(uuid.uuid4())
run_mode_norm = str(run_mode).strip().lower()
if run_mode_norm not in ("incremental", "full"):
    raise ValueError(f"Invalid run_mode='{run_mode}'. Expected 'incremental' or 'full'.")

max_quarantine_pct_val = float(max_quarantine_pct)
vacuum_hours_val = int(vacuum_retention_hours)
drop_dax_flag = str(drop_legacy_dax).strip().lower() == "true"

for schema_name in ("meta", "silver", "gold"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

dq_buffer = []

def log_dq(layer, table_name, rule_name, severity, total_rows, failed_rows, status, details=""):
    dq_buffer.append((
        run_id,
        datetime.now(timezone.utc),
        str(layer),
        str(table_name),
        str(rule_name),
        str(severity),
        int(total_rows),
        int(failed_rows),
        str(status),
        str(details),
    ))

def flush_dq_results():
    if not dq_buffer:
        return
    schema_ddl = (
        "run_id STRING, executed_at TIMESTAMP, layer STRING, table_name STRING, "
        "rule_name STRING, severity STRING, total_rows BIGINT, failed_rows BIGINT, "
        "status STRING, details STRING"
    )
    dq_df = spark.createDataFrame(dq_buffer, schema=schema_ddl)
    dq_df.write.format("delta").mode("append").saveAsTable("meta.dq_results")
    dq_buffer.clear()

def table_exists(full_name):
    return spark.catalog.tableExists(full_name)

def get_watermark(source_table):
    if run_mode_norm == "full" or not table_exists("meta.watermarks"):
        return None
    row = (
        spark.table("meta.watermarks")
        .filter(F.col("source_table") == source_table)
        .select("watermark_ts")
        .first()
    )
    return row["watermark_ts"] if row else None

def upsert_watermarks(wm_rows):
    if not wm_rows:
        return
    schema_ddl = "source_table STRING, watermark_ts TIMESTAMP, updated_at TIMESTAMP, run_id STRING"
    now_ts = datetime.now(timezone.utc)
    rows = [(tbl, wm, now_ts, run_id) for tbl, wm in wm_rows if wm is not None]
    if not rows:
        return
    src_df = spark.createDataFrame(rows, schema=schema_ddl)
    if not table_exists("meta.watermarks"):
        src_df.write.format("delta").mode("overwrite").saveAsTable("meta.watermarks")
    else:
        (
            DeltaTable.forName(spark, "meta.watermarks").alias("t")
            .merge(src_df.alias("s"), "t.source_table = s.source_table")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

def read_deduplicated_bronze(table_name, pk_col):
    df = spark.table(table_name)
    w = Window.partitionBy(pk_col).orderBy(F.col("ModifiedDate").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

def fail_critical(layer, table_name, rule_name, total_rows, failed_rows, message):
    log_dq(layer, table_name, rule_name, "CRITICAL", total_rows, failed_rows, "FAILED", message)
    raise ValueError(f"[{layer}.{table_name}] {rule_name}: {message}")

try:
    # ------------------------------------------------------------
    # 1. Read & validate Bronze sources
    # ------------------------------------------------------------
    required_bronze_cols = {
        "bronze.customer": ["CustomerID", "FirstName", "LastName", "CompanyName", "ModifiedDate"],
        "bronze.product": ["ProductID", "Name", "ProductNumber", "Color", "ProductCategoryID", "StandardCost", "ListPrice", "ModifiedDate"],
        "bronze.product_category": ["ProductCategoryID", "Name", "ModifiedDate"],
        "bronze.sales_order_header": ["SalesOrderID", "OrderDate", "DueDate", "ShipDate", "Status", "CustomerID", "ModifiedDate"],
        "bronze.sales_order_detail": ["SalesOrderID", "SalesOrderDetailID", "OrderQty", "ProductID", "UnitPrice", "UnitPriceDiscount", "ModifiedDate"],
    }
    pk_map = {
        "bronze.customer": "CustomerID",
        "bronze.product": "ProductID",
        "bronze.product_category": "ProductCategoryID",
        "bronze.sales_order_header": "SalesOrderID",
        "bronze.sales_order_detail": "SalesOrderDetailID",
    }

    bronze_dfs = {}
    bronze_max_wm = {}

    for tbl, req_cols in required_bronze_cols.items():
        raw_df = spark.table(tbl)
        missing = [c for c in req_cols if c not in raw_df.columns]
        if missing:
            fail_critical("bronze", tbl.split(".")[1], "required_columns", 0, len(missing), f"Missing columns: {missing}")

        dedup_df = read_deduplicated_bronze(tbl, pk_map[tbl]).cache()
        cnt = dedup_df.count()
        if cnt == 0:
            fail_critical("bronze", tbl.split(".")[1], "non_empty_source", 0, 1, "Table is empty.")

        null_pk = dedup_df.filter(F.col(pk_map[tbl]).isNull()).count()
        if null_pk > 0:
            fail_critical("bronze", tbl.split(".")[1], "non_null_pk", cnt, null_pk, f"Null PKs found: {null_pk}")

        log_dq("bronze", tbl.split(".")[1], "schema_and_pk_check", "CRITICAL", cnt, 0, "PASSED")
        bronze_dfs[tbl] = dedup_df
        bronze_max_wm[tbl] = dedup_df.agg(F.max("ModifiedDate")).first()[0]

    customers = bronze_dfs["bronze.customer"]
    products = bronze_dfs["bronze.product"]
    categories = bronze_dfs["bronze.product_category"]
    orders = bronze_dfs["bronze.sales_order_header"]
    order_details = bronze_dfs["bronze.sales_order_detail"]

    # ------------------------------------------------------------
    # 2. Gold Dimensions: dim_customer (MERGE) & dim_product (SCD2)
    # ------------------------------------------------------------
    dim_customer_src = (
        customers
        .select(
            F.col("CustomerID").cast("bigint").alias("customer_id"),
            F.trim(F.concat_ws(" ", F.col("FirstName"), F.col("LastName"))).cast("string").alias("customer_name"),
            F.col("CompanyName").cast("string").alias("company_name"),
        )
    )
    if not table_exists("gold.dim_customer"):
        dim_customer_src.write.format("delta").mode("overwrite").saveAsTable("gold.dim_customer")
    else:
        (
            DeltaTable.forName(spark, "gold.dim_customer").alias("t")
            .merge(dim_customer_src.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdate(
                condition="coalesce(t.customer_name, '') != coalesce(s.customer_name, '') OR coalesce(t.company_name, '') != coalesce(s.company_name, '')",
                set={"customer_name": "s.customer_name", "company_name": "s.company_name"},
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    log_dq("gold", "dim_customer", "dimension_merge", "CRITICAL", dim_customer_src.count(), 0, "PASSED")

    # SCD Type 2 for gold.dim_product
    dim_product_incoming = (
        products.alias("p")
        .join(categories.alias("pc"), F.col("p.ProductCategoryID") == F.col("pc.ProductCategoryID"), "left")
        .select(
            F.col("p.ProductID").cast("bigint").alias("product_id"),
            F.col("p.Name").cast("string").alias("product_name"),
            F.col("p.ProductNumber").cast("string").alias("product_number"),
            F.col("p.Color").cast("string").alias("product_color"),
            F.col("p.ProductCategoryID").cast("bigint").alias("product_category_id"),
            F.col("pc.Name").cast("string").alias("product_category_name"),
            F.col("p.StandardCost").cast("decimal(18,4)").alias("standard_cost"),
            F.col("p.ListPrice").cast("decimal(18,4)").alias("list_price"),
            F.greatest(F.col("p.ModifiedDate"), F.coalesce(F.col("pc.ModifiedDate"), F.col("p.ModifiedDate"))).alias("source_modified_at"),
        )
        .withColumn(
            "attribute_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.coalesce(F.col("product_name"), F.lit("")),
                    F.coalesce(F.col("product_number"), F.lit("")),
                    F.coalesce(F.col("product_color"), F.lit("")),
                    F.coalesce(F.col("product_category_id").cast("string"), F.lit("")),
                    F.coalesce(F.col("product_category_name"), F.lit("")),
                    F.coalesce(F.col("standard_cost").cast("string"), F.lit("")),
                    F.coalesce(F.col("list_price").cast("string"), F.lit("")),
                ),
                256,
            ),
        )
    )

    scd2_init_needed = (
        not table_exists("gold.dim_product")
        or "product_sk" not in spark.table("gold.dim_product").columns
        or run_mode_norm == "full"
    )

    if scd2_init_needed:
        w_sk = Window.orderBy("product_id")
        dim_product_init = (
            dim_product_incoming
            .withColumn("product_sk", F.row_number().over(w_sk).cast("bigint"))
            .withColumn("effective_from", F.to_timestamp(F.lit("1900-01-01 00:00:00")))
            .withColumn("effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
            .withColumn("is_current", F.lit(True))
            .select(
                "product_sk", "product_id", "product_name", "product_number", "product_color",
                "product_category_id", "product_category_name", "standard_cost", "list_price",
                "attribute_hash", "effective_from", "effective_to", "is_current",
            )
        )
        dim_product_init.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_product")
        scd2_changes = dim_product_init.count()
    else:
        existing_dim = spark.table("gold.dim_product")
        max_sk = existing_dim.agg(F.coalesce(F.max("product_sk"), F.lit(0))).first()[0]
        current_dim = existing_dim.filter(F.col("is_current") == True).select("product_id", "attribute_hash", "effective_from")

        changes_df = (
            dim_product_incoming.alias("s")
            .join(current_dim.alias("t"), F.col("s.product_id") == F.col("t.product_id"), "left")
            .filter(F.col("t.product_id").isNull() | (F.col("s.attribute_hash") != F.col("t.attribute_hash")))
            .select(
                "s.*",
                F.when(
                    F.col("t.product_id").isNull(),
                    F.to_timestamp(F.lit("1900-01-01 00:00:00")),
                ).otherwise(
                    F.greatest(F.col("s.source_modified_at"), F.expr("t.effective_from + INTERVAL 1 SECOND"))
                ).alias("new_effective_from"),
            )
            .cache()
        )
        scd2_changes = changes_df.count()
        if scd2_changes > 0:
            # Close existing active versions for changed product_ids
            (
                DeltaTable.forName(spark, "gold.dim_product").alias("t")
                .merge(changes_df.alias("s"), "t.product_id = s.product_id AND t.is_current = true")
                .whenMatchedUpdate(
                    condition="t.attribute_hash != s.attribute_hash",
                    set={"effective_to": "s.new_effective_from", "is_current": "false"},
                )
                .execute()
            )
            w_new = Window.orderBy("product_id")
            new_versions = (
                changes_df
                .withColumn("product_sk", (F.lit(max_sk) + F.row_number().over(w_new)).cast("bigint"))
                .withColumn("effective_from", F.col("new_effective_from"))
                .withColumn("effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59")))
                .withColumn("is_current", F.lit(True))
                .select(
                    "product_sk", "product_id", "product_name", "product_number", "product_color",
                    "product_category_id", "product_category_name", "standard_cost", "list_price",
                    "attribute_hash", "effective_from", "effective_to", "is_current",
                )
            )
            new_versions.write.format("delta").mode("append").saveAsTable("gold.dim_product")

    # Validate SCD2 invariants
    persisted_dim_product = spark.table("gold.dim_product")
    active_dups = persisted_dim_product.filter(F.col("is_current") == True).groupBy("product_id").count().filter(F.col("count") > 1).count()
    if active_dups > 0:
        fail_critical("gold", "dim_product", "scd2_single_active_row", persisted_dim_product.count(), active_dups, "Multiple active rows per product_id.")
    sk_dups = persisted_dim_product.groupBy("product_sk").count().filter(F.col("count") > 1).count()
    if sk_dups > 0:
        fail_critical("gold", "dim_product", "unique_surrogate_key", persisted_dim_product.count(), sk_dups, "Duplicate product_sk found.")
    log_dq("gold", "dim_product", "scd2_integrity", "CRITICAL", persisted_dim_product.count(), 0, "PASSED", f"changes={scd2_changes}")

    # ------------------------------------------------------------
    # 3. Incremental selection for Silver & Fact Sales
    # ------------------------------------------------------------
    silver_schema_upgrade = (
        not table_exists("silver.sales")
        or "row_hash" not in spark.table("silver.sales").columns
    )
    fact_schema_upgrade = (
        not table_exists("gold.fact_sales")
        or "product_sk" not in spark.table("gold.fact_sales").columns
    )

    wm_detail = get_watermark("bronze.sales_order_detail")
    wm_header = get_watermark("bronze.sales_order_header")
    wm_cust = get_watermark("bronze.customer")
    wm_prod = get_watermark("bronze.product")
    wm_cat = get_watermark("bronze.product_category")

    full_silver_rebuild = (
        run_mode_norm == "full"
        or silver_schema_upgrade
        or fact_schema_upgrade
        or wm_detail is None
        or wm_header is None
    )

    if full_silver_rebuild:
        target_details = order_details
    else:
        changed_order_ids_from_detail = order_details.filter(F.col("ModifiedDate") > F.lit(wm_detail)).select("SalesOrderID")
        changed_order_ids_from_header = orders.filter(F.col("ModifiedDate") > F.lit(wm_header)).select("SalesOrderID")
        changed_cust_ids = customers.filter(F.col("ModifiedDate") > F.lit(wm_cust)).select("CustomerID") if wm_cust else customers.limit(0).select("CustomerID")
        changed_prod_ids = products.filter(F.col("ModifiedDate") > F.lit(wm_prod)).select("ProductID") if wm_prod else products.limit(0).select("ProductID")
        changed_cat_ids = categories.filter(F.col("ModifiedDate") > F.lit(wm_cat)).select("ProductCategoryID") if wm_cat else categories.limit(0).select("ProductCategoryID")

        affected_orders = (
            changed_order_ids_from_detail
            .union(changed_order_ids_from_header)
            .union(orders.join(changed_cust_ids, "CustomerID", "inner").select("SalesOrderID"))
            .union(
                order_details
                .join(products.join(changed_cat_ids, "ProductCategoryID", "inner").select("ProductID").union(changed_prod_ids), "ProductID", "inner")
                .select("SalesOrderID")
            )
            .distinct()
        )
        target_details = order_details.join(affected_orders, "SalesOrderID", "inner")

    sales_candidate = (
        target_details.alias("d")
        .join(orders.alias("h"), F.col("d.SalesOrderID") == F.col("h.SalesOrderID"), "inner")
        .join(products.alias("p"), F.col("d.ProductID") == F.col("p.ProductID"), "left")
        .join(categories.alias("pc"), F.col("p.ProductCategoryID") == F.col("pc.ProductCategoryID"), "left")
        .join(customers.alias("c"), F.col("h.CustomerID") == F.col("c.CustomerID"), "left")
        .select(
            F.col("h.SalesOrderID").cast("bigint").alias("sales_order_id"),
            F.col("d.SalesOrderDetailID").cast("bigint").alias("sales_order_detail_id"),
            F.to_date(F.col("h.OrderDate")).alias("order_date"),
            F.to_date(F.col("h.DueDate")).alias("due_date"),
            F.to_date(F.col("h.ShipDate")).alias("ship_date"),
            F.col("h.Status").cast("integer").alias("order_status"),
            F.col("h.CustomerID").cast("bigint").alias("customer_id"),
            F.trim(F.concat_ws(" ", F.col("c.FirstName"), F.col("c.LastName"))).cast("string").alias("customer_name"),
            F.col("c.CompanyName").cast("string").alias("company_name"),
            F.col("d.ProductID").cast("bigint").alias("product_id"),
            F.col("p.Name").cast("string").alias("product_name"),
            F.col("p.ProductNumber").cast("string").alias("product_number"),
            F.col("p.Color").cast("string").alias("product_color"),
            F.col("p.ProductCategoryID").cast("bigint").alias("product_category_id"),
            F.col("pc.Name").cast("string").alias("product_category_name"),
            F.col("d.OrderQty").cast("integer").alias("order_quantity"),
            F.col("d.UnitPrice").cast("decimal(18,4)").alias("unit_price"),
            F.col("d.UnitPriceDiscount").cast("decimal(18,4)").alias("unit_price_discount"),
            (F.col("d.OrderQty") * F.col("d.UnitPrice") * (F.lit(1) - F.col("d.UnitPriceDiscount"))).cast("decimal(18,2)").alias("line_total"),
            F.greatest(
                F.col("d.ModifiedDate"),
                F.col("h.ModifiedDate"),
                F.coalesce(F.col("p.ModifiedDate"), F.col("d.ModifiedDate")),
                F.coalesce(F.col("c.ModifiedDate"), F.col("d.ModifiedDate")),
            ).alias("source_modified_at"),
        )
        .withColumn(
            "row_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("sales_order_id").cast("string"),
                    F.col("order_date").cast("string"),
                    F.coalesce(F.col("due_date").cast("string"), F.lit("")),
                    F.coalesce(F.col("ship_date").cast("string"), F.lit("")),
                    F.col("order_status").cast("string"),
                    F.col("customer_id").cast("string"),
                    F.coalesce(F.col("customer_name"), F.lit("")),
                    F.col("product_id").cast("string"),
                    F.coalesce(F.col("product_name"), F.lit("")),
                    F.col("order_quantity").cast("string"),
                    F.col("unit_price").cast("string"),
                    F.col("unit_price_discount").cast("string"),
                    F.col("line_total").cast("string"),
                ),
                256,
            ),
        )
        .cache()
    )

    candidate_count = sales_candidate.count()
    quarantined_count = 0
    merged_silver_count = 0
    valid_silver = None

    if candidate_count > 0:
        # --------------------------------------------------------
        # 4. Row-level Data Quality & Quarantine
        # --------------------------------------------------------
        dup_w = Window.partitionBy("sales_order_detail_id")
        evaluated = (
            sales_candidate
            .withColumn("_pk_count", F.count("*").over(dup_w))
            .withColumn("_recalc_total", (F.col("order_quantity") * F.col("unit_price") * (F.lit(1) - F.col("unit_price_discount"))).cast("decimal(18,2)"))
            .withColumn(
                "dq_errors",
                F.array_compact(
                    F.array(
                        F.when(F.col("sales_order_detail_id").isNull() | F.col("sales_order_id").isNull(), F.lit("missing_order_keys")),
                        F.when(F.col("_pk_count") > 1, F.lit("duplicate_sales_order_detail_id")),
                        F.when(F.col("order_date").isNull(), F.lit("missing_order_date")),
                        F.when(F.col("customer_id").isNull() | F.col("customer_name").isNull() | (F.length(F.trim(F.col("customer_name"))) == 0), F.lit("missing_customer")),
                        F.when(F.col("product_id").isNull() | F.col("product_name").isNull() | F.col("product_number").isNull(), F.lit("missing_product")),
                        F.when(F.col("product_category_id").isNull() | F.col("product_category_name").isNull(), F.lit("missing_category")),
                        F.when(F.col("order_quantity").isNull() | (F.col("order_quantity") <= 0), F.lit("invalid_quantity")),
                        F.when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), F.lit("invalid_unit_price")),
                        F.when(F.col("unit_price_discount").isNull() | (F.col("unit_price_discount") < 0) | (F.col("unit_price_discount") > 1), F.lit("invalid_discount")),
                        F.when(F.col("line_total").isNull() | (F.col("line_total") < 0), F.lit("invalid_line_total")),
                        F.when(F.col("due_date") < F.col("order_date"), F.lit("due_date_before_order_date")),
                        F.when(F.col("ship_date") < F.col("order_date"), F.lit("ship_date_before_order_date")),
                        F.when(F.abs(F.col("line_total") - F.col("_recalc_total")) > F.lit(0.01), F.lit("line_total_mismatch")),
                    )
                ),
            )
            .cache()
        )

        quarantine_df = (
            evaluated
            .filter(F.size(F.col("dq_errors")) > 0)
            .drop("_pk_count", "_recalc_total")
            .withColumn("dq_error_reason", F.concat_ws("; ", F.col("dq_errors")))
            .withColumn("quarantined_at", F.current_timestamp())
            .withColumn("run_id", F.lit(run_id))
            .drop("dq_errors")
        )
        quarantined_count = quarantine_df.count()
        if quarantined_count > 0:
            quarantine_df.write.format("delta").mode("append").saveAsTable("silver.sales_quarantine")

        quarantine_pct = (quarantined_count / candidate_count) * 100.0
        log_dq(
            "silver",
            "sales",
            "row_level_business_rules",
            "QUARANTINE",
            candidate_count,
            quarantined_count,
            "QUARANTINED" if quarantined_count > 0 else "PASSED",
            f"quarantine_pct={quarantine_pct:.2f}%",
        )

        if quarantine_pct > max_quarantine_pct_val:
            fail_critical(
                "silver",
                "sales",
                "max_quarantine_threshold",
                candidate_count,
                quarantined_count,
                f"Quarantine rate {quarantine_pct:.2f}% exceeds threshold {max_quarantine_pct_val:.2f}%.",
            )

        valid_silver = (
            evaluated
            .filter(F.size(F.col("dq_errors")) == 0)
            .drop("_pk_count", "_recalc_total", "dq_errors")
            .cache()
        )
        merged_silver_count = valid_silver.count()

        if full_silver_rebuild:
            valid_silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver.sales")
        else:
            (
                DeltaTable.forName(spark, "silver.sales").alias("t")
                .merge(valid_silver.alias("s"), "t.sales_order_detail_id = s.sales_order_detail_id")
                .whenMatchedUpdate(condition="t.row_hash != s.row_hash", set={c: f"s.{c}" for c in valid_silver.columns})
                .whenNotMatchedInsertAll()
                .execute()
            )
    else:
        log_dq("silver", "sales", "incremental_batch", "QUARANTINE", 0, 0, "PASSED", "No new or modified rows since last watermark.")

    persisted_silver = spark.table("silver.sales")

    # ------------------------------------------------------------
    # 5. Gold Date Dimension & Fact Sales (MERGE)
    # ------------------------------------------------------------
    date_bounds = (
        persisted_silver
        .select(
            F.least(F.col("order_date"), F.col("due_date"), F.coalesce(F.col("ship_date"), F.col("due_date"))).alias("min_d"),
            F.greatest(F.col("order_date"), F.col("due_date"), F.coalesce(F.col("ship_date"), F.col("order_date"))).alias("max_d"),
        )
        .agg(F.min("min_d").alias("min_d"), F.max("max_d").alias("max_d"))
        .first()
    )
    if date_bounds["min_d"] is None or date_bounds["max_d"] is None:
        fail_critical("gold", "dim_date", "date_range_check", 0, 1, "Silver sales date range is empty.")

    dim_date_src = (
        spark.range(1)
        .select(F.explode(F.sequence(F.lit(date_bounds["min_d"]), F.lit(date_bounds["max_d"]), F.expr("INTERVAL 1 DAY"))).alias("full_date"))
        .select(
            F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("full_date"),
            F.year("full_date").alias("year"),
            F.quarter("full_date").alias("quarter_number"),
            F.concat(F.lit("Q"), F.quarter("full_date")).alias("quarter_name"),
            F.month("full_date").alias("month_number"),
            F.date_format("full_date", "MMMM").alias("month_name"),
            F.date_format("full_date", "yyyy-MM").alias("year_month"),
            F.weekofyear("full_date").alias("week_of_year"),
            F.dayofmonth("full_date").alias("day_of_month"),
            F.dayofweek("full_date").alias("day_of_week_number"),
            F.date_format("full_date", "EEEE").alias("day_of_week_name"),
            F.when(F.dayofweek("full_date").isin(1, 7), F.lit(True)).otherwise(F.lit(False)).alias("is_weekend"),
        )
    )
    dim_date_src.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dim_date")

    # Build Fact Sales using point-in-time SCD2 lookup to gold.dim_product
    silver_for_fact = persisted_silver if full_silver_rebuild else valid_silver
    if (full_silver_rebuild or merged_silver_count > 0) and silver_for_fact is not None:
        dim_prod_scd2 = spark.table("gold.dim_product").select("product_sk", "product_id", "effective_from", "effective_to", "is_current")
        fact_src = (
            silver_for_fact.alias("s")
            .join(
                dim_prod_scd2.alias("dp"),
                (F.col("s.product_id") == F.col("dp.product_id"))
                & (F.col("s.order_date").cast("timestamp") >= F.col("dp.effective_from"))
                & (F.col("s.order_date").cast("timestamp") < F.col("dp.effective_to")),
                "left",
            )
            .select(
                F.col("s.sales_order_detail_id").cast("bigint").alias("sales_order_detail_id"),
                F.col("s.sales_order_id").cast("bigint").alias("sales_order_id"),
                F.date_format(F.col("s.order_date"), "yyyyMMdd").cast("int").alias("order_date_key"),
                F.when(F.col("s.due_date").isNotNull(), F.date_format(F.col("s.due_date"), "yyyyMMdd").cast("int")).alias("due_date_key"),
                F.when(F.col("s.ship_date").isNotNull(), F.date_format(F.col("s.ship_date"), "yyyyMMdd").cast("int")).alias("ship_date_key"),
                F.col("s.customer_id").cast("bigint").alias("customer_id"),
                F.col("s.product_id").cast("bigint").alias("product_id"),
                F.col("dp.product_sk").cast("bigint").alias("product_sk"),
                F.col("s.order_status").cast("int").alias("order_status"),
                F.col("s.order_quantity").cast("int").alias("order_quantity"),
                F.col("s.unit_price").cast("decimal(18,4)").alias("unit_price"),
                F.col("s.unit_price_discount").cast("decimal(18,4)").alias("unit_price_discount"),
                F.col("s.line_total").cast("decimal(18,2)").alias("line_total"),
                F.date_format(F.col("s.order_date"), "yyyy-MM").alias("order_year_month") # NEW: partition column
            )
        )
        if full_silver_rebuild:
            fact_src.write.format("delta") \
                .mode("overwrite") \
                .option("overwriteSchema", "true") \
                .partitionBy("order_year_month") \
                .saveAsTable("gold.fact_sales")
        else:
            (
                DeltaTable.forName(spark, "gold.fact_sales").alias("t")
                .merge(fact_src.alias("s"), "t.sales_order_detail_id = s.sales_order_detail_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )

    # ------------------------------------------------------------
    # 6. Referential Integrity & Silver-to-Gold Reconciliation
    # ------------------------------------------------------------
    persisted_fact = spark.table("gold.fact_sales")
    persisted_cust = spark.table("gold.dim_customer")
    persisted_date = spark.table("gold.dim_date")

    fk_checks = [
        ("fk_customer", persisted_fact, "customer_id", persisted_cust, "customer_id"),
        ("fk_product_sk", persisted_fact, "product_sk", persisted_dim_product, "product_sk"),
        ("fk_order_date", persisted_fact, "order_date_key", persisted_date, "date_key"),
        ("fk_due_date", persisted_fact.filter(F.col("due_date_key").isNotNull()), "due_date_key", persisted_date, "date_key"),
        ("fk_ship_date", persisted_fact.filter(F.col("ship_date_key").isNotNull()), "ship_date_key", persisted_date, "date_key"),
    ]
    fact_cnt = persisted_fact.count()
    for rule_name, f_df, f_col, d_df, d_col in fk_checks:
        unmatched = f_df.alias("f").join(d_df.alias("d"), F.col(f"f.{f_col}") == F.col(f"d.{d_col}"), "left_anti").count()
        if unmatched > 0:
            fail_critical("gold", "fact_sales", rule_name, fact_cnt, unmatched, f"{unmatched} unmatched rows on {f_col}.")
        log_dq("gold", "fact_sales", rule_name, "CRITICAL", fact_cnt, 0, "PASSED")

    s_tot = persisted_silver.agg(F.count("*").alias("cnt"), F.sum("order_quantity").alias("qty"), F.round(F.sum("line_total"), 2).alias("sales")).first()
    g_tot = persisted_fact.agg(F.count("*").alias("cnt"), F.sum("order_quantity").alias("qty"), F.round(F.sum("line_total"), 2).alias("sales")).first()
    if s_tot["cnt"] != g_tot["cnt"] or s_tot["qty"] != g_tot["qty"] or s_tot["sales"] != g_tot["sales"]:
        fail_critical(
            "gold",
            "fact_sales",
            "silver_to_gold_reconciliation",
            s_tot["cnt"],
            abs(int(s_tot["cnt"]) - int(g_tot["cnt"])),
            f"Mismatch silver={s_tot.asDict()} vs gold={g_tot.asDict()}",
        )
    log_dq("gold", "fact_sales", "silver_to_gold_reconciliation", "CRITICAL", g_tot["cnt"], 0, "PASSED", f"sales={g_tot['sales']}, qty={g_tot['qty']}")

    # ------------------------------------------------------------
    # 7. Advance watermarks, drop legacy gold.dax if requested, Optimize & Vacuum
    # ------------------------------------------------------------
    upsert_watermarks(list(bronze_max_wm.items()))

    if drop_dax_flag:
        spark.sql("DROP TABLE IF EXISTS gold.dax")

    optimize_targets = [
        ("silver.sales", "ZORDER BY (order_date, sales_order_id)"),
        ("gold.fact_sales", "ZORDER BY (order_date_key, customer_id, product_sk)"),
        ("gold.dim_product", "ZORDER BY (product_id, is_current)"),
        ("gold.dim_customer", "ZORDER BY (customer_id)"),
        ("gold.dim_date", ""),
    ]
    for tbl, zorder in optimize_targets:
        spark.sql(f"OPTIMIZE {tbl} {zorder}".strip())
        spark.sql(f"VACUUM {tbl} RETAIN {vacuum_hours_val} HOURS")

    summary = {
        "status": "Succeeded",
        "run_id": run_id,
        "run_mode": run_mode_norm,
        "candidate_sales_rows": int(candidate_count),
        "merged_silver_rows": int(merged_silver_count),
        "quarantined_rows": int(quarantined_count),
        "scd2_product_changes": int(scd2_changes),
        "gold_fact_rows": int(g_tot["cnt"]),
        "gold_total_quantity": int(g_tot["qty"] or 0),
        "gold_total_sales": float(g_tot["sales"] or 0),
    }
    print(json.dumps(summary, indent=2))
finally:
    flush_dq_results()

notebookutils.notebook.exit(json.dumps(summary))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
