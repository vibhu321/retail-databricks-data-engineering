"""Clean and validate Bronze orders."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.common.validation import require_columns, split_valid_invalid

REQUIRED_COLUMNS = [
    "order_id", "customer_id", "order_timestamp", "order_status",
    "currency", "order_total", "updated_at",
]

def transform_orders(bronze_orders_df):
    require_columns(bronze_orders_df, REQUIRED_COLUMNS)

    typed_df = (
        bronze_orders_df
        .withColumn("order_id", F.trim(F.col("order_id").cast("string")))
        .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
        .withColumn("order_timestamp", F.to_timestamp("order_timestamp"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("order_total", F.col("order_total").cast("decimal(12,2)"))
        .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
        .withColumn("currency", F.upper(F.trim(F.col("currency"))))
    )

    allowed_statuses = ["CREATED", "PAID", "SHIPPED", "COMPLETED", "CANCELLED"]
    valid_condition = (
        F.col("order_id").isNotNull()
        & (F.col("order_id") != "")
        & F.col("customer_id").isNotNull()
        & F.col("order_timestamp").isNotNull()
        & F.col("updated_at").isNotNull()
        & F.col("order_total").isNotNull()
        & (F.col("order_total") >= 0)
        & F.col("order_status").isin(allowed_statuses)
        & F.col("currency").isNotNull()
    )

    valid_df, invalid_df = split_valid_invalid(typed_df, valid_condition)

    # For equal updated_at values, add a stable source sequence as tie-breaker.
    dedupe_window = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
    clean_df = (
        valid_df
        .withColumn("_row_number", F.row_number().over(dedupe_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    quarantine_df = invalid_df.withColumn(
        "rejection_reason", F.lit("Failed one or more order validation rules")
    )
    return clean_df, quarantine_df

# Example:
# bronze = spark.table("<catalog>.<schema>.bronze_orders")
# clean, quarantine = transform_orders(bronze)
