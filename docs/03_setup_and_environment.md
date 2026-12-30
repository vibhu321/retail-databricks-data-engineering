# 3. Setup and Environment

## Primary environment: Databricks Free Edition
Build the core project using features available in your workspace. Entitlements can vary, so verify feature availability in the current UI.

## Setup
1. Sign in to Databricks.
2. Create a project folder or Git folder.
3. Create notebooks or Python source files for each layer.
4. Create a project schema/namespace supported by your workspace.
5. Upload small synthetic CSV files to a supported workspace location or volume.
6. Test reading one source file.
7. Record input paths in local configuration; avoid committing account-specific paths.

## First Spark check
```python
print("Spark version:", spark.version)
print("Project setup check passed")
```

## Run Bronze ingestion
1. Open the project as a Databricks Git folder and attach compute.
2. Upload `customers.csv`, `products.csv`, `orders.csv`, `order_items.csv` and
   `payments.csv` to a workspace-supported location, such as a Unity Catalog volume.
3. Open and run `notebooks/01_bronze_ingestion.py`.
4. Set `source_directory` to the directory containing the CSVs (for example,
   `/Volumes/workspace/retail_lakehouse/source_data`) and confirm the target catalog
   and schema widgets point to the existing project schema.
5. Review the output counts and verify the resulting `bronze_customers_starter`,
   `bronze_products_starter`, `bronze_orders_starter`, `bronze_order_items_starter`
   and `bronze_payments_starter` tables. The `_starter` suffix keeps this project's
   tables separate from any pre-existing Bronze tables. Re-running appends another
   snapshot with a new run ID by default.

The notebook imports the shared helper from `src/`; run it from the project Git
folder, not as a standalone workspace copy. Bronze tables are append-oriented, so
replay behavior is intentionally not business-row idempotency.

## Free Edition guidance
- Start with managed Delta tables and workspace-supported storage.
- Do not assume external ADLS Gen2 paths, credentials or external locations are available.
- If external storage integration is unavailable, continue with supported workspace storage.
- Keep transformation logic storage-agnostic where practical.
- Treat ADF/ADLS integration as an optional Azure stage.

## Security
Never hardcode keys, passwords or tokens. Use supported secret management for cloud credentials. Use synthetic customer/payment data only.
