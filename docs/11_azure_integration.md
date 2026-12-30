# 11. Optional Azure Integration

This extension may require separately provisioned Azure resources, permissions and billing.

## Target architecture
```text
Azure sources / landing
        |
        v
Azure Data Factory
        |
        v
ADLS Gen2
        |
        v
Azure Databricks
 Bronze -> Silver -> Gold
        |
        v
Databricks SQL / Power BI
```

## ADLS layout
```text
abfss://<container>@<storage-account>.dfs.core.windows.net/
  retail/
    landing/customers/
    landing/products/
    landing/orders/
    landing/payments/
    bronze/
    silver/
    gold/
    quarantine/
```

## ADF pipeline parameters
`source_name`, `source_path`, `target_table`, `load_type`, `watermark_column`, `last_successful_watermark`.

Suggested flow: lookup metadata → read watermark → copy/trigger ingestion → invoke Databricks transformation → update watermark after success → audit and notify.

## Security
Prefer managed identity/service principal and supported Unity Catalog storage credentials/external locations. Avoid account keys in notebooks or Git. Apply least privilege.

## Azure DevOps CI/CD
Validate Python formatting/tests, run static checks, validate SQL/config, deploy notebooks or Databricks Asset Bundles, and separate dev/prod configuration. Exact deployment depends on workspace setup.
