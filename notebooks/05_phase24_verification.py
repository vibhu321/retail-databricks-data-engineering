# Databricks notebook source
# Verify Silver/quarantine outputs, SCD2 and watermarks, replay stability, and Gold reconciliation.

from pathlib import Path
from datetime import datetime
import tempfile
import sys
import uuid
import zipfile

from pyspark.sql import functions as F

project_root = next(
    (
        candidate
        for candidate in (Path.cwd(), *Path.cwd().parents)
        if (candidate / "src" / "silver" / "run_pipeline.py").is_file()
    ),
    None,
)
if project_root is None:
    source_bundle = Path(
        "/Volumes/workspace/retail_lakehouse/raw_files/project_bundle/retail_phase24_src.zip"
    )
    if not source_bundle.is_file():
        raise FileNotFoundError(
            "Run from the Databricks Git folder or upload retail_phase24_src.zip "
            "to the project_bundle volume directory."
        )
    project_root = Path(tempfile.mkdtemp(prefix="retail_phase24_")).resolve()
    with zipfile.ZipFile(source_bundle) as bundle:
        for member in bundle.namelist():
            resolved_member = (project_root / member).resolve()
            if project_root not in resolved_member.parents and resolved_member != project_root:
                raise ValueError(f"Unsafe project bundle path: {member}")
        bundle.extractall(project_root)
    if not (project_root / "src" / "silver" / "run_pipeline.py").is_file():
        raise RuntimeError("The uploaded project bundle does not contain src/silver/run_pipeline.py.")
sys.path.insert(0, str(project_root))

from src.gold.build_sales_summary import (
    build_customer_metrics,
    build_daily_sales,
    build_product_performance,
)
from src.silver.customer_scd2 import apply_customer_scd2
from src.silver.run_pipeline import run_silver_pipeline

catalog = "workspace"
schema = "retail_lakehouse"
namespace = f"{catalog}.{schema}"

expected_row_counts = {
    "silver_customers_starter": 6,
    "silver_products_starter": 6,
    "silver_orders_starter": 7,
    "silver_payments_starter": 7,
    "silver_order_items_starter": 7,
    "quarantine_customers_starter": 0,
    "quarantine_products_starter": 0,
    "quarantine_orders_starter": 1,
    "quarantine_payments_starter": 1,
    "quarantine_order_items_starter": 1,
}
row_counts = {
    table: spark.table(f"{namespace}.{table}").count()
    for table in expected_row_counts
}
assert row_counts == expected_row_counts, (
    f"Unexpected Silver/quarantine row counts: {row_counts}"
)

orders_quarantine = spark.table(f"{namespace}.quarantine_orders_starter").collect()
assert len(orders_quarantine) == 1
assert orders_quarantine[0]["order_id"] == "O008"
assert set(orders_quarantine[0]["rejection_reason"].split("; ")) == {
    "Negative order_total",
    "Unknown customer_id",
}

payments_quarantine = spark.table(f"{namespace}.quarantine_payments_starter").collect()
assert len(payments_quarantine) == 1
assert payments_quarantine[0]["payment_id"] == "PAY008"
assert payments_quarantine[0]["rejection_reason"] == "Unknown order_id"

items_quarantine = spark.table(f"{namespace}.quarantine_order_items_starter").collect()
assert len(items_quarantine) == 1
assert items_quarantine[0]["order_item_id"] == "OI008"
assert items_quarantine[0]["rejection_reason"] == "Unknown order_id"

customer_history = spark.table(f"{namespace}.dim_customer_starter")
history_checks = {
    "history_rows": customer_history.count(),
    "distinct_customers": customer_history.select("customer_id").distinct().count(),
    "current_rows": customer_history.filter(F.col("is_current")).count(),
    "invalid_intervals": customer_history.filter(
        (F.col("is_current") & F.col("effective_end_timestamp").isNotNull())
        | (~F.col("is_current") & F.col("effective_end_timestamp").isNull())
        | (
            F.col("effective_end_timestamp").isNotNull()
            & (F.col("effective_end_timestamp") < F.col("effective_start_timestamp"))
        )
    ).count(),
}
assert history_checks == {
    "history_rows": 6,
    "distinct_customers": 6,
    "current_rows": 6,
    "invalid_intervals": 0,
}, f"Unexpected customer history: {history_checks}"

scd2_test_table = f"{namespace}.phase24_scd2_check_{uuid.uuid4().hex}"
scd2_columns = [
    "customer_id",
    "first_name",
    "last_name",
    "email",
    "city",
    "country",
    "updated_at",
]
initial_customer = spark.createDataFrame(
    [
        (
            "TEST001",
            "Test",
            "Customer",
            "test@example.com",
            "Delhi",
            "India",
            datetime(2026, 1, 1),
        )
    ],
    scd2_columns,
)
updated_customer = spark.createDataFrame(
    [
        (
            "TEST001",
            "Test",
            "Customer",
            "test@example.com",
            "Pune",
            "India",
            datetime(2026, 1, 2),
        )
    ],
    scd2_columns,
)
same_timestamp_correction = spark.createDataFrame(
    [
        (
            "TEST001",
            "Test",
            "Customer",
            "test@example.com",
            "Pune Corrected",
            "India",
            datetime(2026, 1, 2),
        )
    ],
    scd2_columns,
)
late_customer = spark.createDataFrame(
    [
        (
            "TEST001",
            "Test",
            "Customer",
            "test@example.com",
            "Mumbai",
            "India",
            datetime(2025, 12, 31),
        )
    ],
    scd2_columns,
)
try:
    apply_customer_scd2(
        spark,
        initial_customer,
        scd2_test_table,
        full_refresh=True,
    )
    apply_customer_scd2(spark, updated_customer, scd2_test_table)
    apply_customer_scd2(spark, updated_customer, scd2_test_table)
    apply_customer_scd2(spark, same_timestamp_correction, scd2_test_table)
    apply_customer_scd2(spark, late_customer, scd2_test_table)
    scd2_test_history = spark.table(scd2_test_table)
    expired_test_row = scd2_test_history.filter(~F.col("is_current")).first()
    current_test_row = scd2_test_history.filter(F.col("is_current")).first()
    scd2_behavior_checks = {
        "history_rows": scd2_test_history.count(),
        "current_rows": scd2_test_history.filter(F.col("is_current")).count(),
        "expired_city": expired_test_row["city"],
        "expired_end": expired_test_row["effective_end_timestamp"],
        "current_city": current_test_row["city"],
        "current_start": current_test_row["effective_start_timestamp"],
    }
    assert scd2_behavior_checks == {
        "history_rows": 2,
        "current_rows": 1,
        "expired_city": "Delhi",
        "expired_end": datetime(2026, 1, 2),
        "current_city": "Pune Corrected",
        "current_start": datetime(2026, 1, 2),
    }, f"Unexpected SCD2 update/correction/late-arrival result: {scd2_behavior_checks}"
finally:
    spark.sql(f"DROP TABLE IF EXISTS {scd2_test_table}")

watermark_table = spark.table(f"{namespace}.pipeline_watermarks_starter")
watermarks = {
    row["dataset"]: row["last_successful_watermark"]
    for row in watermark_table.select("dataset", "last_successful_watermark").collect()
}
bronze_tables = {
    "customers": "bronze_customers_starter",
    "products": "bronze_products_starter",
    "orders": "bronze_orders_starter",
    "payments": "bronze_payments_starter",
    "order_items": "bronze_order_items_starter",
}
expected_watermarks = {
    dataset: spark.table(f"{namespace}.{table}")
    .agg(F.max(F.to_timestamp("updated_at")).alias("max_updated_at"))
    .first()["max_updated_at"]
    for dataset, table in bronze_tables.items()
}
assert watermarks == expected_watermarks, (
    f"Watermarks do not match Bronze source maxima: {watermarks}"
)

silver_orders = spark.table(f"{namespace}.silver_orders_starter")
silver_order_items = spark.table(f"{namespace}.silver_order_items_starter")
silver_products = spark.table(f"{namespace}.silver_products_starter")
gold_expectations = {
    "agg_daily_sales_starter": build_daily_sales(silver_orders),
    "agg_customer_metrics_starter": build_customer_metrics(silver_orders),
    "agg_product_performance_starter": build_product_performance(
        silver_order_items,
        silver_orders,
        silver_products,
    ),
}
gold_reconciliation = {}
for table, expected_df in gold_expectations.items():
    actual_df = spark.table(f"{namespace}.{table}").select(*expected_df.columns)
    missing_rows = expected_df.exceptAll(actual_df).count()
    extra_rows = actual_df.exceptAll(expected_df).count()
    gold_reconciliation[table] = {
        "expected_rows": expected_df.count(),
        "actual_rows": actual_df.count(),
        "missing_rows": missing_rows,
        "extra_rows": extra_rows,
    }
    assert missing_rows == 0 and extra_rows == 0, (
        f"Gold reconciliation failed for {table}: {gold_reconciliation[table]}"
    )

replay_tables = {
    "silver_customers_starter": ["customer_id"],
    "silver_products_starter": ["product_id"],
    "silver_orders_starter": ["order_id"],
    "silver_payments_starter": ["payment_id"],
    "silver_order_items_starter": ["order_item_id"],
    "quarantine_customers_starter": ["quarantine_id"],
    "quarantine_products_starter": ["quarantine_id"],
    "quarantine_orders_starter": ["quarantine_id"],
    "quarantine_payments_starter": ["quarantine_id"],
    "quarantine_order_items_starter": ["quarantine_id"],
    "dim_customer_starter": ["customer_id", "effective_start_timestamp"],
}


def snapshot(table: str, keys: list[str]) -> list[str]:
    return (
        spark.table(f"{namespace}.{table}")
        .orderBy(*keys)
        .toJSON()
        .collect()
    )


before_replay = {
    table: snapshot(table, keys)
    for table, keys in replay_tables.items()
}
watermarks_before_replay = watermarks
replay_run_id = str(uuid.uuid4())
run_silver_pipeline(
    spark,
    catalog,
    schema,
    mode="incremental",
    overlap_days=1,
    run_id=replay_run_id,
)
after_replay = {
    table: snapshot(table, keys)
    for table, keys in replay_tables.items()
}
changed_tables = [
    table
    for table in replay_tables
    if before_replay[table] != after_replay[table]
]
watermarks_after_replay = {
    row["dataset"]: row["last_successful_watermark"]
    for row in spark.table(f"{namespace}.pipeline_watermarks_starter")
    .select("dataset", "last_successful_watermark")
    .collect()
}
assert not changed_tables, f"Replay changed table contents: {changed_tables}"
assert watermarks_after_replay == watermarks_before_replay, (
    f"Replay changed source watermarks: {watermarks_after_replay}"
)

gold_values = {
    "daily_sales": [
        row.asDict(recursive=True)
        for row in spark.table(f"{namespace}.agg_daily_sales_starter")
        .orderBy("sales_date", "currency")
        .collect()
    ],
    "customer_metrics": [
        row.asDict(recursive=True)
        for row in spark.table(f"{namespace}.agg_customer_metrics_starter")
        .orderBy("customer_id")
        .collect()
    ],
    "product_performance": [
        row.asDict(recursive=True)
        for row in spark.table(f"{namespace}.agg_product_performance_starter")
        .orderBy("product_id", "currency")
        .collect()
    ],
}
print(f"Verification replay run ID: {replay_run_id}")
print(f"Silver/quarantine row counts: {row_counts}")
print(
    "Quarantine examples: "
    f"order O008={orders_quarantine[0]['rejection_reason']}; "
    f"payment PAY008={payments_quarantine[0]['rejection_reason']}; "
    f"item OI008={items_quarantine[0]['rejection_reason']}"
)
print(f"Customer SCD2 checks: {history_checks}")
print(f"SCD2 update/correction/late-arrival check: {scd2_behavior_checks}")
print(f"Bronze maximum and committed watermarks: {watermarks}")
print(f"Gold reconciliation (0 missing/extra required): {gold_reconciliation}")
print(f"Exact Gold aggregate rows: {gold_values}")
print("Incremental replay: Silver, quarantine, SCD2, and watermarks unchanged.")
