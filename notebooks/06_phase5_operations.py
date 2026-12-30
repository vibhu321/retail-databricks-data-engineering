# Databricks notebook source
# Review run audit, Delta file layout, Gold totals, and the product metric plan.

from pyspark.sql import functions as F

catalog = "workspace"
schema = "retail_lakehouse"
namespace = f"{catalog}.{schema}"

audit = spark.table(f"{namespace}.pipeline_audit_starter")
display(audit.orderBy(F.desc("completed_at")).limit(20))

tables_to_inspect = [
    "silver_customers_starter",
    "silver_products_starter",
    "silver_orders_starter",
    "silver_payments_starter",
    "silver_order_items_starter",
    "quarantine_orders_starter",
    "dim_customer_starter",
    "agg_daily_sales_starter",
    "agg_customer_metrics_starter",
    "agg_product_performance_starter",
]
table_layout = []
for table in tables_to_inspect:
    table_name = f"{namespace}.{table}"
    detail = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
    table_layout.append(
        {
            "table": table_name,
            "rows": spark.table(table_name).count(),
            "files": detail["numFiles"],
            "size_bytes": detail["sizeInBytes"],
        }
    )
display(spark.createDataFrame(table_layout))

display(
    spark.table(f"{namespace}.agg_daily_sales_starter")
    .groupBy("currency")
    .agg(F.sum("gross_sales").alias("gross_sales"))
    .orderBy("currency")
)

orders = (
    spark.table(f"{namespace}.silver_orders_starter")
    .filter(F.col("order_status").isin("PAID", "SHIPPED", "COMPLETED"))
    .select("order_id", "currency")
)
order_items = spark.table(f"{namespace}.silver_order_items_starter")
products = spark.table(f"{namespace}.silver_products_starter").select(
    "product_id",
    "product_name",
)
product_plan = (
    order_items
    .join(orders, on="order_id", how="inner")
    .join(products, on="product_id", how="inner")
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
product_plan.explain(mode="formatted")
