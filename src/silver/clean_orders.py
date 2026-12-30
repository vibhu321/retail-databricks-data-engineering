"""Clean and validate Bronze orders."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import deduplicate_by_key, require_columns, split_by_rules

REQUIRED_COLUMNS = [
    "order_id",
    "customer_id",
    "order_timestamp",
    "order_status",
    "currency",
    "order_total",
    "updated_at",
]


def transform_orders(
    bronze_orders_df: DataFrame,
    valid_customers_df: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame]:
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

    if valid_customers_df is not None:
        customer_keys = (
            valid_customers_df
            .select("customer_id")
            .distinct()
            .withColumn("_customer_exists", F.lit(True))
        )
        typed_df = typed_df.join(customer_keys, on="customer_id", how="left")

    allowed_statuses = ["CREATED", "PAID", "SHIPPED", "COMPLETED", "CANCELLED"]
    rules = [
        (
            F.col("order_id").isNotNull() & (F.col("order_id") != ""),
            "Missing order_id",
        ),
        (
            F.col("customer_id").isNotNull() & (F.col("customer_id") != ""),
            "Missing customer_id",
        ),
        (F.col("order_timestamp").isNotNull(), "Invalid or missing order_timestamp"),
        (F.col("updated_at").isNotNull(), "Invalid or missing updated_at"),
        (F.col("order_total").isNotNull(), "Invalid or missing order_total"),
        (F.col("order_total") >= 0, "Negative order_total"),
        (F.col("order_status").isin(allowed_statuses), "Invalid order_status"),
        (
            F.col("currency").isNotNull() & (F.length("currency") == 3),
            "Invalid currency code",
        ),
    ]
    if valid_customers_df is not None:
        rules.append((F.col("_customer_exists").isNotNull(), "Unknown customer_id"))

    valid_df, quarantine_df = split_by_rules(typed_df, rules)
    clean_df = deduplicate_by_key(valid_df, ["order_id"])
    if "_customer_exists" in clean_df.columns:
        clean_df = clean_df.drop("_customer_exists")
    if "_customer_exists" in quarantine_df.columns:
        quarantine_df = quarantine_df.drop("_customer_exists")
    return clean_df, quarantine_df
