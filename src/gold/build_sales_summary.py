"""Build daily sales summary from Silver orders."""
from pyspark.sql import functions as F

def build_daily_sales(silver_orders_df):
    qualifying_statuses = ["PAID", "SHIPPED", "COMPLETED"]

    return (
        silver_orders_df
        .filter(F.col("order_status").isin(qualifying_statuses))
        .withColumn("sales_date", F.to_date("order_timestamp"))
        .groupBy("sales_date", "currency")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum("order_total").alias("gross_sales"),
        )
        .withColumn(
            "average_order_value",
            F.col("gross_sales") / F.col("order_count"),
        )
    )

# Example:
# silver = spark.table("<catalog>.<schema>.silver_orders")
# daily = build_daily_sales(silver)
