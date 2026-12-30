"""Clean, validate, and deduplicate Bronze order items."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import deduplicate_by_key, require_columns, split_by_rules

REQUIRED_COLUMNS = [
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "updated_at",
]


def transform_order_items(
    bronze_order_items_df: DataFrame,
    valid_orders_df: DataFrame | None = None,
    valid_products_df: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame]:
    require_columns(bronze_order_items_df, REQUIRED_COLUMNS)
    typed_df = (
        bronze_order_items_df
        .withColumn("order_item_id", F.trim(F.col("order_item_id").cast("string")))
        .withColumn("order_id", F.trim(F.col("order_id").cast("string")))
        .withColumn("product_id", F.trim(F.col("product_id").cast("string")))
        .withColumn("quantity", F.col("quantity").cast("integer"))
        .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    if valid_orders_df is not None:
        order_keys = (
            valid_orders_df
            .select("order_id")
            .distinct()
            .withColumn("_order_exists", F.lit(True))
        )
        typed_df = typed_df.join(order_keys, on="order_id", how="left")
    if valid_products_df is not None:
        product_keys = (
            valid_products_df
            .select("product_id")
            .distinct()
            .withColumn("_product_exists", F.lit(True))
        )
        typed_df = typed_df.join(product_keys, on="product_id", how="left")

    rules = [
        (
            F.col("order_item_id").isNotNull() & (F.col("order_item_id") != ""),
            "Missing order_item_id",
        ),
        (F.col("order_id").isNotNull() & (F.col("order_id") != ""), "Missing order_id"),
        (
            F.col("product_id").isNotNull() & (F.col("product_id") != ""),
            "Missing product_id",
        ),
        (F.col("quantity").isNotNull(), "Invalid or missing quantity"),
        (F.col("quantity") > 0, "Non-positive quantity"),
        (F.col("unit_price").isNotNull(), "Invalid or missing unit_price"),
        (F.col("unit_price") >= 0, "Negative unit_price"),
        (F.col("updated_at").isNotNull(), "Invalid or missing updated_at"),
    ]
    if valid_orders_df is not None:
        rules.append((F.col("_order_exists").isNotNull(), "Unknown order_id"))
    if valid_products_df is not None:
        rules.append((F.col("_product_exists").isNotNull(), "Unknown product_id"))

    valid_df, quarantine_df = split_by_rules(typed_df, rules)
    clean_df = deduplicate_by_key(valid_df, ["order_item_id"])
    for helper_column in ("_order_exists", "_product_exists"):
        if helper_column in clean_df.columns:
            clean_df = clean_df.drop(helper_column)
        if helper_column in quarantine_df.columns:
            quarantine_df = quarantine_df.drop(helper_column)
    return clean_df, quarantine_df
