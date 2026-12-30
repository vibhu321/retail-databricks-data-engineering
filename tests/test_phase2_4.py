import tempfile
import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

from src.gold.build_sales_summary import (
    build_customer_metrics,
    build_daily_sales,
    build_product_performance,
)
from src.silver.clean_customers import transform_customers
from src.silver.clean_orders import transform_orders
from src.silver.customer_scd2 import apply_customer_scd2
from src.silver.incremental import merge_silver_table
import src.silver.run_pipeline as silver_pipeline


@pytest.fixture(scope="module")
def spark():
    builder = (
        SparkSession.builder
        .master("local[1]")
        .appName("retail-phase-two-to-four-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.local.dir", tempfile.gettempdir())
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


def test_transform_customers_normalizes_and_deduplicates(spark):
    bronze = spark.createDataFrame(
        [
            ("C001", "Asha", "Khan", "ASHA@example.com", "Delhi", "India", "2026-01-01T00:00:00Z"),
            ("C001", "Asha", "Khan", "asha@example.com", "Pune", "India", "2026-01-02T00:00:00Z"),
            ("", "Bad", "Key", None, None, None, "2026-01-02T00:00:00Z"),
        ],
        [
            "customer_id",
            "first_name",
            "last_name",
            "email",
            "city",
            "country",
            "updated_at",
        ],
    )

    clean, quarantine = transform_customers(bronze)

    assert clean.count() == 1
    assert clean.first()["city"] == "Pune"
    assert clean.first()["email"] == "asha@example.com"
    assert quarantine.first()["rejection_reason"] == "Missing customer_id"


def test_transform_orders_quarantines_domain_and_reference_failures(spark):
    bronze = spark.createDataFrame(
        [
            ("O001", "C001", "2026-01-01T00:00:00Z", "PAID", "USD", "10.00", "2026-01-01T00:01:00Z"),
            ("O002", "C999", "2026-01-02T00:00:00Z", "UNKNOWN", "USD", "-5.00", "2026-01-02T00:01:00Z"),
        ],
        [
            "order_id",
            "customer_id",
            "order_timestamp",
            "order_status",
            "currency",
            "order_total",
            "updated_at",
        ],
    )
    customers = spark.createDataFrame([("C001",)], ["customer_id"])

    clean, quarantine = transform_orders(bronze, customers)

    assert [row["order_id"] for row in clean.collect()] == ["O001"]
    reasons = quarantine.first()["rejection_reason"]
    assert "Negative order_total" in reasons
    assert "Invalid order_status" in reasons
    assert "Unknown customer_id" in reasons


def test_merge_silver_is_idempotent_for_replayed_batches(spark):
    table_name = f"silver_merge_test_{uuid.uuid4().hex}"
    first_batch = spark.createDataFrame(
        [("O001", "C001", datetime(2026, 1, 1), Decimal("10.00"))],
        ["order_id", "customer_id", "updated_at", "order_total"],
    )
    try:
        merge_silver_table(
            spark,
            first_batch,
            table_name,
            ["order_id"],
            ["order_id", "customer_id", "order_total"],
        )
        merge_silver_table(
            spark,
            first_batch,
            table_name,
            ["order_id"],
            ["order_id", "customer_id", "order_total"],
        )
        assert spark.table(table_name).count() == 1

        updated_batch = spark.createDataFrame(
            [("O001", "C001", datetime(2026, 1, 2), Decimal("12.00"))],
            ["order_id", "customer_id", "updated_at", "order_total"],
        )
        merge_silver_table(
            spark,
            updated_batch,
            table_name,
            ["order_id"],
            ["order_id", "customer_id", "order_total"],
        )
        row = spark.table(table_name).first()
        assert row["order_total"] == Decimal("12.00")
        assert spark.table(table_name).count() == 1
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_customer_scd2_expires_old_version_and_is_idempotent(spark):
    table_name = f"dim_customer_test_{uuid.uuid4().hex}"
    columns = [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "country",
        "updated_at",
    ]
    initial = spark.createDataFrame(
        [("C001", "Asha", "Khan", "asha@example.com", "Delhi", "India", datetime(2026, 1, 1))],
        columns,
    )
    update = spark.createDataFrame(
        [("C001", "Asha", "Khan", "asha@example.com", "Pune", "India", datetime(2026, 1, 2))],
        columns,
    )
    same_timestamp_correction = spark.createDataFrame(
        [("C001", "Asha", "Khan", "asha@example.com", "Delhi NCR", "India", datetime(2026, 1, 1))],
        columns,
    )
    try:
        apply_customer_scd2(spark, initial, table_name)
        apply_customer_scd2(spark, same_timestamp_correction, table_name)
        corrected_history = spark.table(table_name)
        assert corrected_history.count() == 1
        assert corrected_history.first()["city"] == "Delhi NCR"

        apply_customer_scd2(spark, update, table_name)
        apply_customer_scd2(spark, update, table_name)
        history = spark.table(table_name)
        assert history.count() == 2
        assert history.filter("is_current = true").count() == 1
        current = history.filter("is_current = true").first()
        assert current["city"] == "Pune"
        expired = history.filter("is_current = false").first()
        assert expired["city"] == "Delhi NCR"
        assert expired["effective_end_timestamp"] == datetime(2026, 1, 2)
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def test_gold_metrics_use_documented_statuses_and_currency(spark):
    orders = spark.createDataFrame(
        [
            ("O001", "C001", datetime(2026, 1, 1, 9), "COMPLETED", "USD", Decimal("10.00")),
            ("O002", "C001", datetime(2026, 1, 1, 10), "PAID", "USD", Decimal("15.00")),
            ("O003", "C001", datetime(2026, 1, 1, 11), "CANCELLED", "USD", Decimal("4.00")),
            ("O004", "C002", datetime(2026, 1, 1, 12), "CANCELLED", "USD", Decimal("8.00")),
        ],
        [
            "order_id",
            "customer_id",
            "order_timestamp",
            "order_status",
            "currency",
            "order_total",
        ],
    )
    daily = build_daily_sales(orders).filter("currency = 'USD'").first()
    assert daily["order_count"] == 2
    assert daily["gross_sales"] == Decimal("25.00")
    assert daily["completed_order_count"] == 1
    assert daily["cancelled_order_count"] == 2
    assert daily["average_order_value"] == Decimal("12.50")

    customer_metrics = build_customer_metrics(orders).filter("customer_id = 'C001'").first()
    assert customer_metrics["total_orders"] == 2
    assert customer_metrics["lifetime_sales"] == Decimal("25.00")
    assert customer_metrics["is_repeat_customer"] is True

    items = spark.createDataFrame(
        [
            ("OI001", "O001", "P001", 2, Decimal("5.00")),
            ("OI002", "O003", "P001", 1, Decimal("4.00")),
        ],
        ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
    )
    products = spark.createDataFrame(
        [("P001", "Backpack")],
        ["product_id", "product_name"],
    )
    product_metric = build_product_performance(items, orders, products).first()
    assert product_metric["currency"] == "USD"
    assert product_metric["units_sold"] == 2
    assert product_metric["gross_revenue"] == Decimal("10.00")
    assert product_metric["distinct_orders"] == 1


def test_silver_pipeline_audits_success_and_surfaces_failure(spark, monkeypatch):
    schema = f"pipeline_audit_test_{uuid.uuid4().hex}"
    spark.sql(f"CREATE DATABASE {schema}")
    try:
        def successful_run(*args, **kwargs):
            assert args[1] == "spark_catalog"
            assert kwargs["run_id"] == "audit-success"
            return [
                {
                    "dataset": "orders",
                    "silver_rows_processed": 3,
                    "quarantine_rows_processed": 1,
                }
            ]

        monkeypatch.setattr(silver_pipeline, "_run_silver_pipeline", successful_run)
        silver_pipeline.run_silver_pipeline(
            spark,
            "spark_catalog",
            schema,
            run_id="audit-success",
        )

        def failed_run(*args, **kwargs):
            assert args[1] == "spark_catalog"
            assert kwargs["run_id"] == "audit-failure"
            raise ValueError("simulated failure")

        monkeypatch.setattr(silver_pipeline, "_run_silver_pipeline", failed_run)
        with pytest.raises(ValueError, match="simulated failure"):
            silver_pipeline.run_silver_pipeline(
                spark,
                "spark_catalog",
                schema,
                run_id="audit-failure",
            )

        audit = spark.table(
            f"spark_catalog.{schema}.pipeline_audit_starter"
        ).collect()
        by_run_id = {row["pipeline_run_id"]: row for row in audit}
        assert by_run_id["audit-success"]["status"] == "SUCCESS"
        assert by_run_id["audit-success"]["input_rows"] == 4
        assert by_run_id["audit-success"]["output_rows"] == 3
        assert by_run_id["audit-success"]["quarantined_rows"] == 1
        assert by_run_id["audit-success"]["started_at"] is not None
        assert by_run_id["audit-success"]["completed_at"] is not None
        assert by_run_id["audit-failure"]["status"] == "FAILED"
        assert by_run_id["audit-failure"]["error_type"] == "ValueError"
        assert "simulated failure" not in by_run_id["audit-failure"]["error_message"]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")


def test_gold_sql_examples_execute_against_gold_tables(spark):
    schema = f"gold_sql_test_{uuid.uuid4().hex}"
    spark.sql(f"CREATE DATABASE {schema}")
    table_rows = {
        "agg_daily_sales_starter": (
            [
                (
                    datetime(2026, 1, 1).date(),
                    "USD",
                    2,
                    Decimal("25.00"),
                    Decimal("12.50"),
                    1,
                    1,
                )
            ],
            [
                "sales_date",
                "currency",
                "order_count",
                "gross_sales",
                "average_order_value",
                "completed_order_count",
                "cancelled_order_count",
            ],
        ),
        "agg_customer_metrics_starter": (
            [
                (
                    "C001",
                    datetime(2026, 1, 1).date(),
                    datetime(2026, 1, 1).date(),
                    2,
                    Decimal("25.00"),
                    True,
                )
            ],
            [
                "customer_id",
                "first_order_date",
                "last_order_date",
                "total_orders",
                "lifetime_sales",
                "is_repeat_customer",
            ],
        ),
        "agg_product_performance_starter": (
            [("P001", "Backpack", "USD", 2, Decimal("10.00"), 1)],
            [
                "product_id",
                "product_name",
                "currency",
                "units_sold",
                "gross_revenue",
                "distinct_orders",
            ],
        ),
        "silver_orders_starter": (
            [
                ("O001", "COMPLETED", "USD", Decimal("10.00")),
                ("O002", "CANCELLED", "USD", Decimal("4.00")),
            ],
            ["order_id", "order_status", "currency", "order_total"],
        ),
    }

    try:
        for table_name, (rows, columns) in table_rows.items():
            (
                spark.createDataFrame(rows, columns)
                .write.format("delta")
                .mode("overwrite")
                .saveAsTable(f"{schema}.{table_name}")
            )

        sql_path = Path(__file__).resolve().parents[1] / "sql" / "gold_metrics.sql"
        script = "\n".join(
            line
            for line in sql_path.read_text(encoding="utf-8").splitlines()
            if not line.lstrip().startswith("--")
        )
        statements = [
            statement.strip()
            for statement in script.split(";")
            if statement.strip()
        ]
        assert len(statements) == 4

        results = [
            spark.sql(
                statement.replace(
                    "workspace.retail_lakehouse.",
                    f"{schema}.",
                )
            )
            for statement in statements
        ]
        assert results[0].first()["gross_sales"] == Decimal("25.00")
        assert results[1].first()["is_repeat_customer"] is True
        assert results[2].first()["gross_revenue"] == Decimal("10.00")
        assert [row["order_status"] for row in results[3].collect()] == [
            "CANCELLED",
            "COMPLETED",
        ]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
