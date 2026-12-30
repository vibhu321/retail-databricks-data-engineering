"""Delta upserts and persisted source-watermark helpers."""
from datetime import datetime, timedelta
import re

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.validation import add_record_hash, require_columns

WATERMARK_COLUMNS = [
    "dataset",
    "last_successful_watermark",
    "updated_at",
]


def _validate_table_name(table_name: str) -> None:
    if not table_name or not re.fullmatch(r"[A-Za-z0-9_`.]+", table_name):
        raise ValueError(f"Invalid table name: {table_name!r}")


def table_exists(spark: SparkSession, table_name: str) -> bool:
    _validate_table_name(table_name)
    return spark.catalog.tableExists(table_name)


def get_last_watermark(
    spark: SparkSession,
    watermark_table: str,
    dataset: str,
) -> datetime | None:
    if not table_exists(spark, watermark_table):
        return None
    row = (
        spark.table(watermark_table)
        .filter(F.col("dataset") == dataset)
        .agg(F.max("last_successful_watermark").alias("watermark"))
        .first()
    )
    return row["watermark"] if row is not None else None


def prepare_incremental_batch(
    spark: SparkSession,
    source_df: DataFrame,
    dataset: str,
    watermark_table: str,
    *,
    watermark_column: str = "updated_at",
    overlap: timedelta = timedelta(days=1),
) -> tuple[DataFrame, datetime | None]:
    """Filter an overlap window and return the source's candidate high watermark."""
    require_columns(source_df, [watermark_column])
    if overlap < timedelta(0):
        raise ValueError("overlap cannot be negative")

    last_watermark = get_last_watermark(spark, watermark_table, dataset)
    watermark_expr = F.to_timestamp(F.col(watermark_column))
    source_with_watermark = source_df.withColumn("_source_watermark", watermark_expr)
    candidate_watermark = (
        source_with_watermark
        .agg(F.max("_source_watermark").alias("watermark"))
        .first()["watermark"]
    )
    if last_watermark is None:
        batch_df = source_with_watermark
    else:
        cutoff = last_watermark - overlap
        batch_df = source_with_watermark.filter(
            F.col("_source_watermark") >= F.lit(cutoff)
        )
    return batch_df.drop("_source_watermark"), candidate_watermark


def merge_silver_table(
    spark: SparkSession,
    source_df: DataFrame,
    target_table: str,
    key_columns: list[str],
    business_columns: list[str],
    *,
    watermark_column: str = "updated_at",
) -> int:
    """Idempotently upsert one cleaned batch into a Silver Delta table."""
    _validate_table_name(target_table)
    require_columns(source_df, [*key_columns, watermark_column, *business_columns])
    hashed_df = add_record_hash(source_df, business_columns)
    source_count = hashed_df.count()

    if not table_exists(spark, target_table):
        (
            hashed_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        return source_count

    if source_count == 0:
        return 0

    target_alias = "target"
    source_alias = "source"
    merge_condition = " AND ".join(
        f"{target_alias}.`{column}` = {source_alias}.`{column}`"
        for column in key_columns
    )
    update_condition = (
        f"{source_alias}.`{watermark_column}` > "
        f"{target_alias}.`{watermark_column}` OR "
        f"({source_alias}.`{watermark_column}` = "
        f"{target_alias}.`{watermark_column}` AND "
        f"{source_alias}.`record_hash` <> {target_alias}.`record_hash`)"
    )
    values = {column: f"{source_alias}.`{column}`" for column in hashed_df.columns}
    (
        DeltaTable.forName(spark, target_table)
        .alias(target_alias)
        .merge(hashed_df.alias(source_alias), merge_condition)
        .whenMatchedUpdate(condition=update_condition, set=values)
        .whenNotMatchedInsert(values=values)
        .execute()
    )
    return source_count


def commit_watermark(
    spark: SparkSession,
    watermark_table: str,
    dataset: str,
    watermark: datetime | None,
) -> None:
    """Persist a high watermark only after its dataset writes succeed."""
    if watermark is None:
        return
    _validate_table_name(watermark_table)
    source_df = (
        spark.createDataFrame(
            [(dataset, watermark)],
            ["dataset", "last_successful_watermark"],
        )
        .withColumn("updated_at", F.current_timestamp())
        .select(*WATERMARK_COLUMNS)
    )
    if not table_exists(spark, watermark_table):
        source_df.write.format("delta").mode("overwrite").saveAsTable(watermark_table)
        return

    (
        DeltaTable.forName(spark, watermark_table)
        .alias("target")
        .merge(source_df.alias("source"), "target.dataset = source.dataset")
        .whenMatchedUpdate(
            set={
                "last_successful_watermark": (
                    "greatest(target.last_successful_watermark, "
                    "source.last_successful_watermark)"
                ),
                "updated_at": "source.updated_at",
            }
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def advance_watermark_after_write(
    spark: SparkSession,
    source_df: DataFrame,
    dataset: str,
    watermark_table: str,
    *,
    watermark_column: str = "updated_at",
) -> None:
    """Commit a source high watermark after a successful target write."""
    require_columns(source_df, [watermark_column])
    watermark = (
        source_df
        .agg(F.max(F.to_timestamp(F.col(watermark_column))).alias("watermark"))
        .first()["watermark"]
    )
    commit_watermark(spark, watermark_table, dataset, watermark)
