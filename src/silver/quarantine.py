"""Persist rejected source rows with stable identifiers for safe retries."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.common.validation import require_columns
from src.silver.incremental import table_exists


def write_quarantine(
    spark: SparkSession,
    quarantine_df: DataFrame,
    target_table: str,
    pipeline_run_id: str,
    *,
    full_refresh: bool,
) -> int:
    require_columns(quarantine_df, ["rejection_reason"])
    hash_columns = sorted(quarantine_df.columns)
    persisted_df = (
        quarantine_df
        .withColumn(
            "quarantine_id",
            F.sha2(
                F.to_json(F.struct(*[F.col(column) for column in hash_columns])),
                256,
            ),
        )
        .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
        .dropDuplicates(["quarantine_id"])
    )
    row_count = persisted_df.count()
    if full_refresh or not table_exists(spark, target_table):
        (
            persisted_df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )
        return row_count
    if row_count == 0:
        return 0

    (
        DeltaTable.forName(spark, target_table)
        .alias("target")
        .merge(
            persisted_df.alias("source"),
            "target.quarantine_id = source.quarantine_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return row_count
