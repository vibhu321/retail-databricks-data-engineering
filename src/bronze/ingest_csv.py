"""CSV-to-Bronze ingestion helpers."""
import uuid

from pyspark.sql import functions as F
from pyspark.sql import DataFrame


def read_csv(spark, input_path: str, required_columns: list[str] | None = None) -> DataFrame:
    """Read a CSV and fail fast when its source contract is incomplete."""
    source_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    if required_columns:
        missing = sorted(set(required_columns) - set(source_df.columns))
        if missing:
            raise ValueError(f"Missing required columns for {input_path}: {missing}")

    return source_df


def add_bronze_metadata(
    source_df: DataFrame,
    run_id: str | None = None,
    *,
    source_file: str,
) -> DataFrame:
    """Preserve source traceability and attach a run identifier."""
    if not source_file:
        raise ValueError("source_file cannot be blank")

    return (
        source_df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file", F.lit(source_file))
        .withColumn("run_id", F.lit(run_id or str(uuid.uuid4())))
    )


def ingest_csv(
    spark,
    input_path: str,
    target_table: str,
    required_columns: list[str] | None = None,
    run_id: str | None = None,
) -> dict[str, str | int]:
    """Append a CSV snapshot to a Bronze Delta table and return run counts."""
    if not input_path:
        raise ValueError("input_path cannot be blank")
    if not target_table:
        raise ValueError("target_table cannot be blank")

    source_df = read_csv(spark, input_path, required_columns)
    input_count = source_df.count()
    resolved_run_id = run_id or str(uuid.uuid4())
    bronze_df = add_bronze_metadata(
        source_df,
        resolved_run_id,
        source_file=input_path,
    )
    bronze_df.write.format("delta").mode("append").saveAsTable(target_table)

    output_count = spark.table(target_table).count()
    return {
        "run_id": resolved_run_id,
        "input_count": input_count,
        "output_count": output_count,
    }

# Example:
# ingest_csv(spark, "/Volumes/<catalog>/<schema>/<volume>/orders.csv",
#            "<catalog>.<schema>.bronze_orders")
