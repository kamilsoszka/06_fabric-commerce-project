from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def upsert_scd2_dim_product(
    spark,
    dim_product_incoming,
    run_mode_norm,
    target_table,
    table_exists_func,
    log_dq_func,
    fail_critical_func,
):
    """
    Handles SCD Type 2 logic for gold.dim_product.
    Extracted from TransformAdventureWorks.Notebook for testability.
    """
    scd2_init_needed = (
        not table_exists_func(target_table)
        or "product_sk" not in spark.table(target_table).columns
        or run_mode_norm == "full"
    )

    if scd2_init_needed:
        w_sk = Window.orderBy("product_id")
        dim_product_init = (
            dim_product_incoming.withColumn(
                "product_sk", F.row_number().over(w_sk).cast("bigint")
            )
            .withColumn("effective_from", F.to_timestamp(F.lit("1900-01-01 00:00:00")))
            .withColumn(
                "effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59"))
            )
            .withColumn("is_current", F.lit(True))
            .select(
                "product_sk",
                "product_id",
                "product_name",
                "product_number",
                "product_color",
                "product_category_id",
                "product_category_name",
                "standard_cost",
                "list_price",
                "attribute_hash",
                "effective_from",
                "effective_to",
                "is_current",
            )
        )
        dim_product_init.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(target_table)
        scd2_changes = dim_product_init.count()
    else:
        existing_dim = spark.table(target_table)
        max_sk = existing_dim.agg(
            F.coalesce(F.max("product_sk"), F.lit(0))
        ).first()[0]
        current_dim = existing_dim.filter(F.col("is_current")).select(
            "product_id", "attribute_hash", "effective_from"
        )

        changes_df = (
            dim_product_incoming.alias("s")
            .join(
                current_dim.alias("t"),
                F.col("s.product_id") == F.col("t.product_id"),
                "left",
            )
            .filter(
                F.col("t.product_id").isNull()
                | (F.col("s.attribute_hash") != F.col("t.attribute_hash"))
            )
            .select(
                "s.*",
                F.when(
                    F.col("t.product_id").isNull(),
                    F.to_timestamp(F.lit("1900-01-01 00:00:00")),
                )
                .otherwise(
                    F.greatest(
                        F.col("s.source_modified_at"),
                        F.expr("t.effective_from + INTERVAL 1 SECOND"),
                    )
                )
                .alias("new_effective_from"),
            )
            .cache()
        )
        scd2_changes = changes_df.count()
        if scd2_changes > 0:
            (
                DeltaTable.forName(spark, target_table)
                .alias("t")
                .merge(
                    changes_df.alias("s"),
                    "t.product_id = s.product_id AND t.is_current = true",
                )
                .whenMatchedUpdate(
                    condition="t.attribute_hash != s.attribute_hash",
                    set={"effective_to": "s.new_effective_from", "is_current": "false"},
                )
                .execute()
            )
            w_new = Window.orderBy("product_id")
            new_versions = (
                changes_df.withColumn(
                    "product_sk", (F.lit(max_sk) + F.row_number().over(w_new)).cast("bigint")
                )
                .withColumn("effective_from", F.col("new_effective_from"))
                .withColumn(
                    "effective_to", F.to_timestamp(F.lit("9999-12-31 23:59:59"))
                )
                .withColumn("is_current", F.lit(True))
                .select(
                    "product_sk",
                    "product_id",
                    "product_name",
                    "product_number",
                    "product_color",
                    "product_category_id",
                    "product_category_name",
                    "standard_cost",
                    "list_price",
                    "attribute_hash",
                    "effective_from",
                    "effective_to",
                    "is_current",
                )
            )
            new_versions.write.format("delta").mode("append").saveAsTable(
                target_table
            )
        changes_df.unpersist()

    persisted_dim_product = spark.table(target_table)
    active_dups = (
        persisted_dim_product.filter(F.col("is_current"))
        .groupBy("product_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    if active_dups > 0:
        fail_critical_func(
            "gold",
            "dim_product",
            "scd2_single_active_row",
            persisted_dim_product.count(),
            active_dups,
            "Multiple active rows per product_id.",
        )

    sk_dups = (
        persisted_dim_product.groupBy("product_sk")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    if sk_dups > 0:
        fail_critical_func(
            "gold",
            "dim_product",
            "unique_surrogate_key",
            persisted_dim_product.count(),
            sk_dups,
            "Duplicate product_sk found.",
        )

    log_dq_func(
        "gold",
        "dim_product",
        "scd2_integrity",
        "CRITICAL",
        persisted_dim_product.count(),
        0,
        "PASSED",
        f"changes={scd2_changes}",
    )

    return scd2_changes
