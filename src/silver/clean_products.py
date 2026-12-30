"""Clean, validate, and deduplicate Bronze products."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import deduplicate_by_key, require_columns, split_by_rules

REQUIRED_COLUMNS = [
    "product_id",
    "product_name",
    "unit_price",
    "is_active",
    "updated_at",
]


def transform_products(bronze_products_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    require_columns(bronze_products_df, REQUIRED_COLUMNS)
    typed_df = (
        bronze_products_df
        .withColumn("product_id", F.trim(F.col("product_id").cast("string")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn(
            "category",
            (
                F.trim(F.col("category"))
                if "category" in bronze_products_df.columns
                else F.lit(None).cast("string")
            ),
        )
        .withColumn("unit_price", F.col("unit_price").cast("decimal(12,2)"))
        .withColumn("is_active", F.col("is_active").cast("boolean"))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    valid_df, quarantine_df = split_by_rules(
        typed_df,
        [
            (
                F.col("product_id").isNotNull() & (F.col("product_id") != ""),
                "Missing product_id",
            ),
            (
                F.col("product_name").isNotNull() & (F.col("product_name") != ""),
                "Missing product_name",
            ),
            (F.col("unit_price").isNotNull(), "Invalid or missing unit_price"),
            (F.col("unit_price") >= 0, "Negative unit_price"),
            (F.col("is_active").isNotNull(), "Invalid or missing is_active"),
            (F.col("updated_at").isNotNull(), "Invalid or missing updated_at"),
        ],
    )
    clean_df = deduplicate_by_key(valid_df, ["product_id"])
    return clean_df, quarantine_df
