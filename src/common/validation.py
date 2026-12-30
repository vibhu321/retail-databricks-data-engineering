from pyspark.sql import DataFrame

def require_columns(df: DataFrame, required_columns: list[str]) -> None:
    """Raise a clear error when required columns are missing."""
    missing = sorted(set(required_columns) - set(df.columns))
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

def split_valid_invalid(df: DataFrame, condition):
    """Return valid and invalid DataFrames using a Spark condition."""
    return df.filter(condition), df.filter(~condition)
