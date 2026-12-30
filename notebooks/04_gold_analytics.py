# Databricks notebook source
# Rebuild the isolated Gold aggregate tables from the validated Silver tables.

from pathlib import Path
import tempfile
import sys
import zipfile

project_root = next(
    (
        candidate
        for candidate in (Path.cwd(), *Path.cwd().parents)
        if (candidate / "src" / "gold" / "run_gold.py").is_file()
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
    if not (project_root / "src" / "gold" / "run_gold.py").is_file():
        raise RuntimeError("The uploaded project bundle does not contain src/gold/run_gold.py.")
sys.path.insert(0, str(project_root))

from src.gold.run_gold import build_gold_tables

catalog = "workspace"
schema = "retail_lakehouse"

results = build_gold_tables(spark, catalog, schema)
display(spark.createDataFrame(results))
display(spark.table(f"{catalog}.{schema}.agg_daily_sales_starter").orderBy("sales_date", "currency"))
display(spark.table(f"{catalog}.{schema}.agg_customer_metrics_starter").orderBy("customer_id"))
display(spark.table(f"{catalog}.{schema}.agg_product_performance_starter").orderBy("product_id", "currency"))
