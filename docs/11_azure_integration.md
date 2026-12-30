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
`azure-pipelines.yml` runs the PySpark/Delta test suite on pushes and pull requests to `main`.
The GitHub workflow provides the same checks for this repository. These files validate code;
they do not deploy to Azure.

A deployment stage can validate the Databricks Asset Bundle, then deploy to a development
workspace and require an approval before production. Configure a service connection using
federated identity or another organization-approved short-lived credential mechanism,
scope it to the target workspace, and keep environment-specific identifiers in pipeline
variables. Do not store tokens, storage keys, or service-principal secrets in YAML or Git.

No ADLS Gen2 account, ADF instance, Azure DevOps service connection, or Databricks deployment
credential is provisioned by this repository. The storage layout, orchestration parameters,
and deployment flow above are design guidance only; deployment requires an authorized Azure
subscription and workspace.
