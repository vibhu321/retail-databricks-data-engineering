"""Run Silver validation, quarantine, incremental upserts, and customer history."""
from datetime import datetime, timedelta
import re
import uuid

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.audit import utc_now, write_pipeline_audit
from src.common.validation import add_record_hash
from src.silver.clean_customers import transform_customers
from src.silver.clean_order_items import transform_order_items
from src.silver.clean_orders import transform_orders
from src.silver.clean_payments import transform_payments
from src.silver.clean_products import transform_products
from src.silver.customer_scd2 import apply_customer_scd2
from src.silver.incremental import (
    advance_watermark_after_write,
    commit_watermark,
    merge_silver_table,
    prepare_incremental_batch,
)
from src.silver.quarantine import write_quarantine

DATASET_KEYS = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "payments": ["payment_id"],
    "order_items": ["order_item_id"],
}
BUSINESS_COLUMNS = {
    "customers": ["customer_id", "first_name", "last_name", "email", "city", "country"],
    "products": ["product_id", "product_name", "category", "unit_price", "is_active"],
    "orders": [
        "order_id",
        "customer_id",
        "order_timestamp",
        "order_status",
        "currency",
        "order_total",
    ],
    "payments": [
        "payment_id",
        "order_id",
        "payment_timestamp",
        "payment_method",
        "payment_status",
        "payment_amount",
    ],
    "order_items": [
        "order_item_id",
        "order_id",
        "product_id",
        "quantity",
        "unit_price",
    ],
}


def _validate_identifier(value: str, name: str) -> None:
    if not value or not re.fullmatch(r"[A-Za-z0-9_]+", value):
        raise ValueError(f"{name} must contain only letters, numbers, and underscores.")


def _source_batch(
    spark: SparkSession,
    dataset: str,
    bronze_table: str,
    mode: str,
    watermark_table: str,
    overlap_days: int,
) -> tuple[DataFrame, datetime | None]:
    source_df = spark.table(bronze_table)
    if mode == "incremental":
        return prepare_incremental_batch(
            spark,
            source_df,
            dataset,
            watermark_table,
            overlap=timedelta(days=overlap_days),
        )
    high_watermark = (
        source_df
        .agg(F.max(F.to_timestamp(F.col("updated_at"))).alias("watermark"))
        .first()["watermark"]
    )
    return source_df, high_watermark


def _write_silver(
    spark: SparkSession,
    cleaned_df: DataFrame,
    silver_table: str,
    dataset: str,
    mode: str,
) -> int:
    hashed_df = add_record_hash(cleaned_df, BUSINESS_COLUMNS[dataset])
    if mode == "full":
        (
            hashed_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(silver_table)
        )
        return hashed_df.count()
    return merge_silver_table(
        spark,
        cleaned_df,
        silver_table,
        DATASET_KEYS[dataset],
        BUSINESS_COLUMNS[dataset],
    )


def _run_silver_pipeline(
    spark: SparkSession,
    catalog: str,
    schema: str,
    *,
    mode: str = "full",
    overlap_days: int = 1,
    run_id: str | None = None,
) -> list[dict[str, str | int]]:
    """Transform the five Bronze tables and persist Silver and quarantine outputs.

    A full run replaces the isolated starter outputs. Incremental runs merge by
    business key and advance each source watermark only after its writes succeed.
    """
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    if mode not in {"full", "incremental"}:
        raise ValueError("mode must be 'full' or 'incremental'")
    if overlap_days < 0:
        raise ValueError("overlap_days cannot be negative")

    pipeline_run_id = run_id or str(uuid.uuid4())
    namespace = f"{catalog}.{schema}"
    watermark_table = f"{namespace}.pipeline_watermarks_starter"
    outputs: list[dict[str, str | int]] = []

    def persist(
        dataset: str,
        source_df: DataFrame,
        high_watermark: datetime | None,
        cleaned_df: DataFrame,
        quarantine_df: DataFrame,
    ) -> None:
        silver_table = f"{namespace}.silver_{dataset}_starter"
        quarantine_table = f"{namespace}.quarantine_{dataset}_starter"
        silver_count = _write_silver(
            spark,
            cleaned_df,
            silver_table,
            dataset,
            mode,
        )
        quarantine_count = write_quarantine(
            spark,
            quarantine_df,
            quarantine_table,
            pipeline_run_id,
            full_refresh=mode == "full",
        )
        if dataset == "customers":
            apply_customer_scd2(
                spark,
                cleaned_df,
                f"{namespace}.dim_customer_starter",
                full_refresh=mode == "full",
            )
        if mode == "full":
            advance_watermark_after_write(
                spark,
                source_df,
                dataset,
                watermark_table,
            )
        else:
            commit_watermark(
                spark,
                watermark_table,
                dataset,
                high_watermark,
            )
        outputs.append(
            {
                "dataset": dataset,
                "silver_table": silver_table,
                "silver_rows_processed": silver_count,
                "quarantine_table": quarantine_table,
                "quarantine_rows_processed": quarantine_count,
                "pipeline_run_id": pipeline_run_id,
            }
        )

    customers_source, customers_watermark = _source_batch(
        spark,
        "customers",
        f"{namespace}.bronze_customers_starter",
        mode,
        watermark_table,
        overlap_days,
    )
    customers_clean, customers_quarantine = transform_customers(customers_source)
    persist(
        "customers",
        customers_source,
        customers_watermark,
        customers_clean,
        customers_quarantine,
    )

    products_source, products_watermark = _source_batch(
        spark,
        "products",
        f"{namespace}.bronze_products_starter",
        mode,
        watermark_table,
        overlap_days,
    )
    products_clean, products_quarantine = transform_products(products_source)
    persist(
        "products",
        products_source,
        products_watermark,
        products_clean,
        products_quarantine,
    )

    current_customers = spark.table(f"{namespace}.silver_customers_starter")
    orders_source, orders_watermark = _source_batch(
        spark,
        "orders",
        f"{namespace}.bronze_orders_starter",
        mode,
        watermark_table,
        overlap_days,
    )
    orders_clean, orders_quarantine = transform_orders(
        orders_source,
        valid_customers_df=current_customers,
    )
    persist(
        "orders",
        orders_source,
        orders_watermark,
        orders_clean,
        orders_quarantine,
    )

    current_orders = spark.table(f"{namespace}.silver_orders_starter")
    payments_source, payments_watermark = _source_batch(
        spark,
        "payments",
        f"{namespace}.bronze_payments_starter",
        mode,
        watermark_table,
        overlap_days,
    )
    payments_clean, payments_quarantine = transform_payments(
        payments_source,
        valid_orders_df=current_orders,
    )
    persist(
        "payments",
        payments_source,
        payments_watermark,
        payments_clean,
        payments_quarantine,
    )

    order_items_source, order_items_watermark = _source_batch(
        spark,
        "order_items",
        f"{namespace}.bronze_order_items_starter",
        mode,
        watermark_table,
        overlap_days,
    )
    order_items_clean, order_items_quarantine = transform_order_items(
        order_items_source,
        valid_orders_df=current_orders,
        valid_products_df=spark.table(f"{namespace}.silver_products_starter"),
    )
    persist(
        "order_items",
        order_items_source,
        order_items_watermark,
        order_items_clean,
        order_items_quarantine,
    )
    return outputs


def run_silver_pipeline(
    spark: SparkSession,
    catalog: str,
    schema: str,
    *,
    mode: str = "full",
    overlap_days: int = 1,
    run_id: str | None = None,
) -> list[dict[str, str | int]]:
    """Run Silver processing and persist success or failure metadata."""
    _validate_identifier(catalog, "catalog")
    _validate_identifier(schema, "schema")
    if mode not in {"full", "incremental"}:
        raise ValueError("mode must be 'full' or 'incremental'")
    if overlap_days < 0:
        raise ValueError("overlap_days cannot be negative")

    pipeline_run_id = run_id or str(uuid.uuid4())
    started_at = utc_now()
    audit_table = f"{catalog}.{schema}.pipeline_audit_starter"
    try:
        outputs = _run_silver_pipeline(
            spark,
            catalog,
            schema,
            mode=mode,
            overlap_days=overlap_days,
            run_id=pipeline_run_id,
        )
    except Exception as error:
        try:
            write_pipeline_audit(
                spark,
                audit_table,
                pipeline_name="silver",
                pipeline_run_id=pipeline_run_id,
                catalog_name=catalog,
                schema_name=schema,
                mode=mode,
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
                "Silver processing failed and its failure audit record could not be written "
                f"({type(audit_error).__name__})."
            ) from error
        raise

    output_rows = sum(
        int(result["silver_rows_processed"])
        for result in outputs
    )
    quarantined_rows = sum(
        int(result["quarantine_rows_processed"])
        for result in outputs
    )
    write_pipeline_audit(
        spark,
        audit_table,
        pipeline_name="silver",
        pipeline_run_id=pipeline_run_id,
        catalog_name=catalog,
        schema_name=schema,
        mode=mode,
        started_at=started_at,
        completed_at=utc_now(),
        status="SUCCESS",
        input_rows=output_rows + quarantined_rows,
        output_rows=output_rows,
        quarantined_rows=quarantined_rows,
    )
    return outputs
