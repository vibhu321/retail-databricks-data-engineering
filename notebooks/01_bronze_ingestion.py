# Databricks notebook source
# Run this notebook from the project Git folder with the project schema already created.
# Upload the five synthetic CSV files to a workspace-supported location first.

# COMMAND ----------

from pathlib import Path
import json
import sys
import uuid

# Find the checked-out project root so the notebook uses the shared ingestion helper.
project_root = next(
    (
        candidate
        for candidate in (Path.cwd(), *Path.cwd().parents)
        if (candidate / "src" / "bronze" / "ingest_csv.py").is_file()
    ),
    None,
)
if project_root is None:
    raise FileNotFoundError(
        "Run this notebook from the project's Databricks Git folder so src/ is available."
    )
sys.path.insert(0, str(project_root))

from src.bronze.ingest_csv import ingest_csv

config_path = project_root / "config" / "source_config.example.json"
with config_path.open(encoding="utf-8") as config_file:
    source_config = json.load(config_file)

# COMMAND ----------

dbutils.widgets.text("source_directory", "", "CSV source directory")
dbutils.widgets.text("target_catalog", source_config["catalog"], "Target catalog")
dbutils.widgets.text("target_schema", source_config["schema"], "Target schema")
dbutils.widgets.text("run_id", "", "Optional run ID (generated if blank)")

source_directory = dbutils.widgets.get("source_directory").strip().rstrip("/")
target_catalog = dbutils.widgets.get("target_catalog").strip()
target_schema = dbutils.widgets.get("target_schema").strip()
run_id = dbutils.widgets.get("run_id").strip() or str(uuid.uuid4())

if not source_directory:
    raise ValueError(
        "Set source_directory to the folder containing the uploaded CSV files."
    )

for identifier_name, identifier in (
    ("target_catalog", target_catalog),
    ("target_schema", target_schema),
):
    if not identifier or not identifier.replace("_", "").isalnum():
        raise ValueError(
            f"{identifier_name} must contain only letters, numbers, and underscores."
        )

print(f"Spark version: {spark.version}")
print(f"Bronze target namespace: {target_catalog}.{target_schema}")
print(f"Run ID: {run_id}")

# COMMAND ----------

source_contracts = source_config["sources"]

# COMMAND ----------

results = []
for source in source_contracts:
    source_name = source["name"]
    input_path = f"{source_directory}/{source['file_name']}"
    table_name = f"bronze_{source_name}_starter"
    target_table = f"`{target_catalog}`.`{target_schema}`.`{table_name}`"
    result = ingest_csv(
        spark=spark,
        input_path=input_path,
        target_table=target_table,
        required_columns=source["required_columns"],
        run_id=run_id,
    )
    results.append(
        {
            "source": source_name,
            "target_table": f"{target_catalog}.{target_schema}.{table_name}",
            **result,
        }
    )

display(spark.createDataFrame(results))
