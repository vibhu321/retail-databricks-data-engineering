"""Clean, validate, and deduplicate Bronze customers."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.validation import deduplicate_by_key, require_columns, split_by_rules

REQUIRED_COLUMNS = ["customer_id", "updated_at"]
TEXT_COLUMNS = ["first_name", "last_name", "email", "city", "country"]


def transform_customers(bronze_customers_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    require_columns(bronze_customers_df, REQUIRED_COLUMNS)

    typed_df = bronze_customers_df
    for column in TEXT_COLUMNS:
        if column in typed_df.columns:
            typed_df = typed_df.withColumn(column, F.trim(F.col(column)))
        else:
            typed_df = typed_df.withColumn(column, F.lit(None).cast("string"))
    if "email" in typed_df.columns:
        typed_df = typed_df.withColumn("email", F.lower(F.col("email")))

    typed_df = (
        typed_df
        .withColumn("customer_id", F.trim(F.col("customer_id").cast("string")))
        .withColumn("updated_at", F.to_timestamp("updated_at"))
    )
    valid_df, quarantine_df = split_by_rules(
        typed_df,
        [
            (
                F.col("customer_id").isNotNull() & (F.col("customer_id") != ""),
                "Missing customer_id",
            ),
            (F.col("updated_at").isNotNull(), "Invalid or missing updated_at"),
        ],
    )
    clean_df = deduplicate_by_key(valid_df, ["customer_id"])
    return clean_df, quarantine_df
