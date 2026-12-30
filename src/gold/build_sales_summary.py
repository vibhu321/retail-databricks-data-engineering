"""Build reproducible Gold metrics from validated Silver tables."""
from pyspark.sql import functions as F


QUALIFYING_STATUSES = ["PAID", "SHIPPED", "COMPLETED"]


def build_daily_sales(silver_orders_df):
    return (
        silver_orders_df
        .withColumn("sales_date", F.to_date("order_timestamp"))
        .groupBy("sales_date", "currency")
        .agg(
            F.countDistinct(
                F.when(
                    F.col("order_status").isin(QUALIFYING_STATUSES),
                    F.col("order_id"),
                )
            ).alias("order_count"),
            F.sum(
                F.when(
                    F.col("order_status").isin(QUALIFYING_STATUSES),
                    F.col("order_total"),
                ).otherwise(F.lit(0).cast("decimal(12,2)"))
            ).alias("gross_sales"),
            F.countDistinct(
                F.when(
                    F.col("order_status") == "COMPLETED",
                    F.col("order_id"),
                )
            ).alias("completed_order_count"),
            F.countDistinct(
                F.when(
                    F.col("order_status") == "CANCELLED",
                    F.col("order_id"),
                )
            ).alias("cancelled_order_count"),
        )
        .withColumn(
            "average_order_value",
            F.when(
                F.col("order_count") > 0,
                (F.col("gross_sales") / F.col("order_count")).cast("decimal(18,2)"),
            ),
        )
    )


def build_customer_metrics(silver_orders_df):
    return (
        silver_orders_df
        .filter(F.col("order_status").isin(QUALIFYING_STATUSES))
        .groupBy("customer_id")
        .agg(
            F.min(F.to_date("order_timestamp")).alias("first_order_date"),
            F.max(F.to_date("order_timestamp")).alias("last_order_date"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("order_total").alias("lifetime_sales"),
        )
        .withColumn("is_repeat_customer", F.col("total_orders") >= 2)
    )


def build_product_performance(
    silver_order_items_df,
    silver_orders_df,
    silver_products_df,
):
    qualifying_orders = (
        silver_orders_df
        .filter(F.col("order_status").isin(QUALIFYING_STATUSES))
        .select("order_id", "currency")
    )
    product_names = silver_products_df.select("product_id", "product_name")
    return (
        silver_order_items_df
        .join(qualifying_orders, on="order_id", how="inner")
        .join(product_names, on="product_id", how="inner")
        .withColumn(
            "line_revenue",
            (F.col("quantity") * F.col("unit_price")).cast("decimal(18,2)"),
        )
        .groupBy("product_id", "product_name", "currency")
        .agg(
            F.sum("quantity").alias("units_sold"),
            F.sum("line_revenue").alias("gross_revenue"),
            F.countDistinct("order_id").alias("distinct_orders"),
        )
    )
