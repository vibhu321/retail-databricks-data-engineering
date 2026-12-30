"""Simple CSV-to-Bronze ingestion starter.

Replace the example paths with paths supported by your Databricks workspace.
Append mode is for demonstration; production replay behavior must be designed.
"""
from pyspark.sql import functions as F

def ingest_csv(spark, input_path: str, target_table: str) -> None:
    source_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    bronze_df = (
        source_df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )

    bronze_df.write.format("delta").mode("append").saveAsTable(target_table)

# Example:
# ingest_csv(spark, "/Volumes/<catalog>/<schema>/<volume>/orders.csv",
#            "<catalog>.<schema>.bronze_orders")
