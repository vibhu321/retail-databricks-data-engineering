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

## Free Edition guidance
- Start with managed Delta tables and workspace-supported storage.
- Do not assume external ADLS Gen2 paths, credentials or external locations are available.
- If external storage integration is unavailable, continue with supported workspace storage.
- Keep transformation logic storage-agnostic where practical.
- Treat ADF/ADLS integration as an optional Azure stage.

## Security
Never hardcode keys, passwords or tokens. Use supported secret management for cloud credentials. Use synthetic customer/payment data only.
