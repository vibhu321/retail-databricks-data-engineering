"""Persist minimal pipeline run metadata without copying exception details."""
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

AUDIT_SCHEMA = StructType(
    [
        StructField("pipeline_name", StringType(), False),
        StructField("pipeline_run_id", StringType(), False),
        StructField("catalog_name", StringType(), False),
        StructField("schema_name", StringType(), False),
        StructField("mode", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("completed_at", TimestampType(), False),
        StructField("status", StringType(), False),
        StructField("input_rows", LongType(), False),
        StructField("output_rows", LongType(), False),
        StructField("quarantined_rows", LongType(), False),
        StructField("error_type", StringType(), True),
        StructField("error_message", StringType(), True),
    ]
)


def utc_now() -> datetime:
    """Return a timezone-naive UTC timestamp compatible with Spark TimestampType."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def write_pipeline_audit(
    spark: SparkSession,
    audit_table: str,
    *,
    pipeline_name: str,
    pipeline_run_id: str,
    catalog_name: str,
    schema_name: str,
    mode: str,
    started_at: datetime,
    completed_at: datetime,
    status: str,
    input_rows: int,
    output_rows: int,
    quarantined_rows: int = 0,
    error_type: str | None = None,
    error_message: str | None = None,
) -> None:
    """Append one run record; callers re-raise pipeline failures after recording them."""
    record = [
        (
            pipeline_name,
            pipeline_run_id,
            catalog_name,
            schema_name,
            mode,
            started_at,
            completed_at,
            status,
            input_rows,
            output_rows,
            quarantined_rows,
            error_type,
            error_message,
        )
    ]
    (
        spark.createDataFrame(record, schema=AUDIT_SCHEMA)
        .write.format("delta")
        .mode("append")
        .saveAsTable(audit_table)
    )
