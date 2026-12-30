"""Rebuild the Gold aggregate tables from Silver."""
import re

from pyspark.sql import DataFrame, SparkSession

from src.gold.build_sales_summary import (
    build_customer_metrics,
    build_daily_sales,
    build_product_performance,
)


def _validate_identifier(value: str, name: str) -> None:
    if not value or not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(f"{name} must contain only letters, numbers, and underscores.")


def _replace_table(df: DataFrame, target_table: str) -> int:
    row_count = df.count()
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )
    return row_count


def build_gold_tables(
    spark: SparkSession,
    catalog: str,
    schema: str,
) -> list[dict[str, str | int]]:
    """Rebuild the three documented aggregate tables in the starter namespace."""
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    namespace = f"{catalog}.{schema}"
    orders = spark.table(f"{namespace}.silver_orders_starter")
    order_items = spark.table(f"{namespace}.silver_order_items_starter")
    products = spark.table(f"{namespace}.silver_products_starter")
    definitions = [
        (
            "agg_daily_sales_starter",
            build_daily_sales(orders),
        ),
        (
            "agg_customer_metrics_starter",
            build_customer_metrics(orders),
        ),
        (
            "agg_product_performance_starter",
            build_product_performance(order_items, orders, products),
        ),
    ]
    return [
        {
            "table": f"{namespace}.{table_name}",
            "rows_written": _replace_table(df, f"{namespace}.{table_name}"),
        }
        for table_name, df in definitions
    ]
