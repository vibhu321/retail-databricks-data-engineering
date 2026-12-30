# Databricks notebook source
# Rebuild the isolated Gold aggregate tables from the validated Silver tables.

from pathlib import Path
import sys
import tempfile
import urllib.request
import uuid
import zipfile

project_root = next(
    (
        candidate
        for candidate in (Path.cwd(), *Path.cwd().parents)
        if (candidate / "src" / "gold" / "run_gold.py").is_file()
    ),
    None,
)
source_commit = None
if project_root is None:
    source_commit = "cb35124801cdb30f8882fa69a8c3da08dc13be13"
    archive_url = (
        "https://codeload.github.com/vibhu321/"
        f"retail-databricks-data-engineering/zip/{source_commit}"
    )
    download_dir = Path(tempfile.mkdtemp(prefix="retail_download_", dir="/tmp")).resolve()
    source_archive = download_dir / "source.zip"
    with urllib.request.urlopen(archive_url, timeout=60) as response:
        source_archive.write_bytes(response.read())
    if not source_archive.is_file() or source_archive.stat().st_size == 0:
        raise RuntimeError("The pinned GitHub source archive was not downloaded.")

    project_root = Path(tempfile.mkdtemp(prefix="retail_src_", dir="/tmp")).resolve()
    with zipfile.ZipFile(source_archive) as bundle:
        roots = {name.split("/", 1)[0] for name in bundle.namelist() if name}
        if len(roots) != 1:
            raise RuntimeError(f"Unexpected source archive roots: {sorted(roots)}")
        source_prefix = next(iter(roots)) + "/"
        for member in bundle.infolist():
            if member.is_dir() or not member.filename.startswith(source_prefix):
                continue
            relative_path = member.filename[len(source_prefix):]
            target = (project_root / relative_path).resolve()
            if project_root not in target.parents:
                raise ValueError(f"Unsafe source archive path: {relative_path}")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(bundle.read(member))
    if not (project_root / "src" / "gold" / "run_gold.py").is_file():
        raise RuntimeError("The pinned source archive does not contain src/gold/run_gold.py.")
sys.path.insert(0, str(project_root))

for module_name in tuple(sys.modules):
    if module_name == "src" or module_name.startswith("src."):
        del sys.modules[module_name]

from src.gold.run_gold import build_gold_tables

catalog = "workspace"
schema = "retail_lakehouse"
pipeline_run_id = str(uuid.uuid4())

results = build_gold_tables(spark, catalog, schema, run_id=pipeline_run_id)
print(f"Source version: {source_commit or 'Databricks Git folder'}")
print(f"Gold pipeline run ID: {pipeline_run_id}")
display(spark.createDataFrame(results))
display(spark.table(f"{catalog}.{schema}.agg_daily_sales_starter").orderBy("sales_date", "currency"))
display(spark.table(f"{catalog}.{schema}.agg_customer_metrics_starter").orderBy("customer_id"))
display(spark.table(f"{catalog}.{schema}.agg_product_performance_starter").orderBy("product_id", "currency"))
