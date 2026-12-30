import csv
import tempfile
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

from src.bronze.ingest_csv import add_bronze_metadata, ingest_csv, read_csv


@pytest.fixture(scope="module")
def spark():
    builder = (
        SparkSession.builder
        .master("local[1]")
        .appName("retail-bronze-tests")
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


def test_read_csv_requires_source_columns(spark):
    with tempfile.TemporaryDirectory() as temp_dir:
        csv_path = Path(temp_dir) / "orders.csv"
        csv_path.write_text(
            "order_id,customer_id\nO001,C001\n",
            encoding="utf-8",
        )

        with pytest.raises(ValueError, match="Missing required columns"):
            read_csv(spark, str(csv_path), ["order_id", "order_total"])


def test_add_bronze_metadata_preserves_source_and_run(spark):
    source_df = spark.createDataFrame(
        [("O001", "C001")],
        ["order_id", "customer_id"],
    )

    bronze_df = add_bronze_metadata(
        source_df,
        "run-001",
        source_file="orders.csv",
    )
    row = bronze_df.collect()[0]

    assert row["run_id"] == "run-001"
    assert row["ingestion_timestamp"] is not None
    assert row["source_file"] == "orders.csv"


def test_ingest_csv_writes_delta_and_returns_counts(spark):
    with tempfile.TemporaryDirectory() as temp_dir:
        csv_path = Path(temp_dir) / "products.csv"
        with csv_path.open("w", newline="", encoding="utf-8") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(["product_id", "product_name"])
            writer.writerow(["P001", "Backpack"])
            writer.writerow(["P002", "Mouse"])

        table_name = f"bronze_products_test_{abs(hash(temp_dir))}"
        result = ingest_csv(
            spark,
            str(csv_path),
            table_name,
            ["product_id", "product_name"],
            "run-002",
        )

        table_df = spark.table(table_name)
        assert result["input_count"] == 2
        assert table_df.count() == 2
        assert table_df.filter(table_df.run_id == "run-002").count() == 2


def test_repeated_ingest_preserves_bronze_runs(spark):
    with tempfile.TemporaryDirectory() as temp_dir:
        csv_path = Path(temp_dir) / "customers.csv"
        csv_path.write_text(
            "customer_id,first_name\nC001,Asha\nC002,Ravi\n",
            encoding="utf-8",
        )

        table_name = f"bronze_customers_test_{abs(hash(temp_dir))}"
        ingest_csv(
            spark,
            str(csv_path),
            table_name,
            ["customer_id", "first_name"],
            "run-first",
        )
        result = ingest_csv(
            spark,
            str(csv_path),
            table_name,
            ["customer_id", "first_name"],
            "run-replay",
        )

        table_df = spark.table(table_name)
        assert result["input_count"] == 2
        assert table_df.count() == 4
        assert table_df.filter(table_df.run_id == "run-first").count() == 2
        assert table_df.filter(table_df.run_id == "run-replay").count() == 2
