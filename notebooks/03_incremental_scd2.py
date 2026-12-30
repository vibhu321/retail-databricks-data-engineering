# Databricks notebook source
# Process new or changed Bronze rows with a one-day overlap and idempotent Delta merges.

from pathlib import Path
import tempfile
import sys
import uuid
import zipfile

project_root = next(
    (
        candidate
        for candidate in (Path.cwd(), *Path.cwd().parents)
        if (candidate / "src" / "silver" / "run_pipeline.py").is_file()
    ),
    None,
)
if project_root is None:
    source_bundle = Path(
        "/Volumes/workspace/retail_lakehouse/raw_files/project_bundle/retail_phase24_src.zip"
    )
    if not source_bundle.is_file():
        raise FileNotFoundError(
            "Run from the Databricks Git folder or upload retail_phase24_src.zip "
            "to the project_bundle volume directory."
        )
    project_root = Path(tempfile.mkdtemp(prefix="retail_phase24_")).resolve()
    with zipfile.ZipFile(source_bundle) as bundle:
        for member in bundle.namelist():
            resolved_member = (project_root / member).resolve()
            if project_root not in resolved_member.parents and resolved_member != project_root:
                raise ValueError(f"Unsafe project bundle path: {member}")
        bundle.extractall(project_root)
    if not (project_root / "src" / "silver" / "run_pipeline.py").is_file():
        raise RuntimeError("The uploaded project bundle does not contain src/silver/run_pipeline.py.")
sys.path.insert(0, str(project_root))

from src.silver.run_pipeline import run_silver_pipeline

catalog = "workspace"
schema = "retail_lakehouse"
pipeline_run_id = str(uuid.uuid4())

results = run_silver_pipeline(
    spark,
    catalog,
    schema,
    mode="incremental",
    overlap_days=1,
    run_id=pipeline_run_id,
)
print(f"Pipeline run ID: {pipeline_run_id}")
display(spark.createDataFrame(results))

display(
    spark.table(f"{catalog}.{schema}.pipeline_watermarks_starter")
    .orderBy("dataset")
)
display(spark.table(f"{catalog}.{schema}.dim_customer_starter").orderBy("customer_id", "effective_start_timestamp"))
