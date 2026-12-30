"""Clean, validate, and deduplicate Bronze payments."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import deduplicate_by_key, require_columns, split_by_rules

REQUIRED_COLUMNS = [
    "payment_id",
    "order_id",
    "payment_timestamp",
    "payment_status",
    "payment_amount",
    "updated_at",
]
ALLOWED_STATUSES = ["AUTHORIZED", "CAPTURED", "FAILED", "REFUNDED"]


def transform_payments(
    bronze_payments_df: DataFrame,
    valid_orders_df: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame]:
    require_columns(bronze_payments_df, REQUIRED_COLUMNS)
    typed_df = (
        bronze_payments_df
        .withColumn("payment_id", F.trim(F.col("payment_id").cast("string")))
        .withColumn("order_id", F.trim(F.col("order_id").cast("string")))
        .withColumn("payment_timestamp", F.to_timestamp("payment_timestamp"))
        .withColumn("payment_status", F.upper(F.trim(F.col("payment_status"))))
        .withColumn("payment_amount", F.col("payment_amount").cast("decimal(12,2)"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    if "payment_method" in typed_df.columns:
        typed_df = typed_df.withColumn(
            "payment_method",
            F.upper(F.trim(F.col("payment_method"))),
        )
    else:
        typed_df = typed_df.withColumn(
            "payment_method",
            F.lit(None).cast("string"),
        )

    if valid_orders_df is not None:
        order_keys = (
            valid_orders_df
            .select("order_id")
            .distinct()
            .withColumn("_order_exists", F.lit(True))
        )
        typed_df = typed_df.join(order_keys, on="order_id", how="left")

    rules = [
        (
            F.col("payment_id").isNotNull() & (F.col("payment_id") != ""),
            "Missing payment_id",
        ),
        (F.col("order_id").isNotNull() & (F.col("order_id") != ""), "Missing order_id"),
        (
            F.col("payment_timestamp").isNotNull(),
            "Invalid or missing payment_timestamp",
        ),
        (F.col("updated_at").isNotNull(), "Invalid or missing updated_at"),
        (F.col("payment_amount").isNotNull(), "Invalid or missing payment_amount"),
        (F.col("payment_amount") >= 0, "Negative payment_amount"),
        (F.col("payment_status").isin(ALLOWED_STATUSES), "Invalid payment_status"),
    ]
    if valid_orders_df is not None:
        rules.append((F.col("_order_exists").isNotNull(), "Unknown order_id"))

    valid_df, quarantine_df = split_by_rules(typed_df, rules)
    clean_df = deduplicate_by_key(valid_df, ["payment_id"])
    if "_order_exists" in clean_df.columns:
        clean_df = clean_df.drop("_order_exists")
    if "_order_exists" in quarantine_df.columns:
        quarantine_df = quarantine_df.drop("_order_exists")
    return clean_df, quarantine_df
