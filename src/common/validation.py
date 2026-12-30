from pyspark.sql import DataFrame
from pyspark.sql import Column, Window, functions as F

def require_columns(df: DataFrame, required_columns: list[str]) -> None:
    """Raise a clear error when required columns are missing."""
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

def split_valid_invalid(df: DataFrame, condition: Column) -> tuple[DataFrame, DataFrame]:
    """Return valid and invalid DataFrames using a Spark condition."""
    safe_condition = F.coalesce(condition, F.lit(False))
    return df.filter(safe_condition), df.filter(~safe_condition)


def split_by_rules(
    df: DataFrame,
    rules: list[tuple[Column, str]],
) -> tuple[DataFrame, DataFrame]:
    """Split rows while retaining every failed rule as a quarantine reason."""
    violations = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason),
        )
        for condition, reason in rules
    ]
    checked_df = df.withColumn(
        "_rejection_reason",
        F.concat_ws("; ", *violations),
    )
    valid_df = (
        checked_df
        .filter(F.col("_rejection_reason") == "")
        .drop("_rejection_reason")
    )
    invalid_df = (
        checked_df
        .filter(F.col("_rejection_reason") != "")
        .withColumnRenamed("_rejection_reason", "rejection_reason")
    )
    return valid_df, invalid_df


def deduplicate_by_key(
    df: DataFrame,
    key_columns: list[str],
    updated_at_column: str = "updated_at",
) -> DataFrame:
    """Choose the latest record per key with deterministic tie breakers."""
    require_columns(df, [*key_columns, updated_at_column])
    payload_columns = sorted(
        column
        for column in df.columns
        if column not in key_columns
        and column not in {"_dedupe_hash", "_row_number"}
    )
    ranked_df = df.withColumn(
        "_dedupe_hash",
        F.sha2(
            F.to_json(F.struct(*[F.col(column) for column in payload_columns])),
            256,
        ),
    )
    ordering = [F.col(updated_at_column).desc_nulls_last()]
    for column in ("ingestion_timestamp", "run_id"):
        if column in df.columns:
            ordering.append(F.col(column).desc_nulls_last())
    ordering.append(F.col("_dedupe_hash").desc())

    dedupe_window = Window.partitionBy(*key_columns).orderBy(*ordering)
    return (
        ranked_df
        .withColumn("_row_number", F.row_number().over(dedupe_window))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_dedupe_hash")
    )


def add_record_hash(
    df: DataFrame,
    business_columns: list[str],
    hash_column: str = "record_hash",
) -> DataFrame:
    """Add a stable hash for business-value change detection."""
    require_columns(df, business_columns)
    return df.withColumn(
        hash_column,
        F.sha2(
            F.to_json(F.struct(*[F.col(column) for column in business_columns])),
            256,
        ),
    )
