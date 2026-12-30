"""Rebuild the Gold aggregate tables from Silver."""
import re
import uuid

from pyspark.sql import DataFrame, SparkSession

from src.common.audit import utc_now, write_pipeline_audit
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


def _build_gold_tables(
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


def build_gold_tables(
    spark: SparkSession,
    catalog: str,
    schema: str,
    *,
    run_id: str | None = None,
) -> list[dict[str, str | int]]:
    """Rebuild Gold aggregates and persist success or failure metadata."""
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")

    pipeline_run_id = run_id or str(uuid.uuid4())
    started_at = utc_now()
    namespace = f"{catalog}.{schema}"
    audit_table = f"{namespace}.pipeline_audit_starter"
    try:
        input_rows = sum(
            spark.table(f"{namespace}.{table}").count()
            for table in (
                "silver_orders_starter",
                "silver_order_items_starter",
                "silver_products_starter",
            )
        )
        outputs = _build_gold_tables(spark, catalog, schema)
    except Exception as error:
        try:
            write_pipeline_audit(
                spark,
                audit_table,
                pipeline_name="gold",
                pipeline_run_id=pipeline_run_id,
                catalog_name=catalog,
                schema_name=schema,
                mode="full",
                started_at=started_at,
                completed_at=utc_now(),
                status="FAILED",
                input_rows=0,
                output_rows=0,
                error_type=type(error).__name__,
                error_message="Pipeline failed; inspect the original exception output for details.",
            )
        except Exception as audit_error:
            raise RuntimeError(
                "Gold processing failed and its failure audit record could not be written "
                f"({type(audit_error).__name__})."
            ) from error
        raise

    output_rows = sum(int(result["rows_written"]) for result in outputs)
    write_pipeline_audit(
        spark,
        audit_table,
        pipeline_name="gold",
        pipeline_run_id=pipeline_run_id,
        catalog_name=catalog,
        schema_name=schema,
        mode="full",
        started_at=started_at,
        completed_at=utc_now(),
        status="SUCCESS",
        input_rows=input_rows,
        output_rows=output_rows,
    )
    return outputs
