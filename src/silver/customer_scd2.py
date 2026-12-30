"""Maintain customer attribute history with Delta Lake SCD Type 2."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.common.validation import add_record_hash, require_columns
from src.silver.incremental import table_exists

CUSTOMER_KEYS = ["customer_id"]
DEFAULT_TRACKED_COLUMNS = [
    "first_name",
    "last_name",
    "email",
    "city",
    "country",
]


def apply_customer_scd2(
    spark: SparkSession,
    customers_df: DataFrame,
    target_table: str,
    tracked_columns: list[str] = DEFAULT_TRACKED_COLUMNS,
    *,
    full_refresh: bool = False,
) -> int:
    """Expire changed current rows and insert one current version per customer."""
    require_columns(customers_df, [*CUSTOMER_KEYS, "updated_at", *tracked_columns])
    source_df = add_record_hash(customers_df, tracked_columns)
    history_columns = [
        *customers_df.columns,
        "record_hash",
        "effective_start_timestamp",
        "effective_end_timestamp",
        "is_current",
    ]
    source_with_history = (
        source_df
        .withColumn("effective_start_timestamp", F.col("updated_at"))
        .withColumn("effective_end_timestamp", F.lit(None).cast("timestamp"))
        .withColumn("is_current", F.lit(True))
    )
    source_count = source_with_history.count()

    if full_refresh or not table_exists(spark, target_table):
        (
            source_with_history
            .select(*history_columns)
            .write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        return source_count
    if source_count == 0:
        return 0

    current_df = (
        spark.table(target_table)
        .filter(F.col("is_current"))
        .select(
            F.col("customer_id").alias("_current_customer_id"),
            F.col("record_hash").alias("_current_record_hash"),
            F.col("updated_at").alias("_current_updated_at"),
        )
    )
    compared_df = source_with_history.join(
        current_df,
        source_with_history.customer_id == current_df._current_customer_id,
        "left",
    )
    is_new = F.col("_current_customer_id").isNull()
    has_newer_change = (
        F.col("updated_at") > F.col("_current_updated_at")
    ) & (F.col("record_hash") != F.col("_current_record_hash"))
    same_timestamp_correction = (
        F.col("updated_at") == F.col("_current_updated_at")
    ) & (F.col("record_hash") != F.col("_current_record_hash"))
    changed_df = compared_df.filter(
        is_new | has_newer_change | same_timestamp_correction
    )
    changed_rows = changed_df.count()
    if changed_rows == 0:
        return 0

    new_customer_rows = changed_df.filter(is_new).select(*history_columns).withColumn(
        "_merge_key",
        F.col("customer_id"),
    ).withColumn("_expire", F.lit(False)).withColumn("_replace_current", F.lit(False))
    changed_customer_rows = changed_df.filter(has_newer_change).select(*history_columns)
    expire_rows = (
        changed_customer_rows
        .withColumn("_merge_key", F.col("customer_id"))
        .withColumn("_expire", F.lit(True))
        .withColumn("_replace_current", F.lit(False))
    )
    replacement_rows = (
        changed_customer_rows
        .withColumn("_merge_key", F.lit(None).cast("string"))
        .withColumn("_expire", F.lit(False))
        .withColumn("_replace_current", F.lit(False))
    )
    correction_rows = (
        changed_df
        .filter(same_timestamp_correction)
        .select(*history_columns)
        .withColumn("_merge_key", F.col("customer_id"))
        .withColumn("_expire", F.lit(False))
        .withColumn("_replace_current", F.lit(True))
    )
    staged_df = (
        new_customer_rows
        .unionByName(expire_rows)
        .unionByName(replacement_rows)
        .unionByName(correction_rows)
    )
    merge_condition = (
        "target.customer_id = source._merge_key AND target.is_current = true"
    )
    insert_values = {
        column: f"source.`{column}`"
        for column in history_columns
    }
    (
        DeltaTable.forName(spark, target_table)
        .alias("target")
        .merge(staged_df.alias("source"), merge_condition)
        .whenMatchedUpdate(
            condition="source._expire = true",
            set={
                "effective_end_timestamp": "source.updated_at",
                "is_current": "false",
            },
        )
        .whenMatchedUpdate(
            condition="source._replace_current = true",
            set={
                column: f"source.`{column}`"
                for column in history_columns
            },
        )
        .whenNotMatchedInsert(
            condition="source._expire = false",
            values=insert_values,
        )
        .execute()
    )
    return changed_rows
