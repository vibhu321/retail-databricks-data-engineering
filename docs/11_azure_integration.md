# 11. Phase 6: Azure Integration and Delivery Design

## Status and scope

**Design complete; Azure deployment not provisioned or verified.** This phase defines a secure target for moving the Free Edition project to Azure. An authorized subscription, resource groups, storage account, Data Factory instance, Databricks workspace, network policy, and deployment identity are prerequisites for implementation. Do not represent this design as a production deployment.

## Target architecture

```mermaid
flowchart LR
    subgraph DataPlane["Azure data plane - target design"]
        Source["Retail source systems"]
        ADF["Azure Data Factory<br/>metadata-driven orchestration"]
        Landing[("ADLS Gen2<br/>landing / immutable source")]
        DBX["Azure Databricks<br/>Jobs + PySpark"]
        UC["Unity Catalog<br/>catalogs + external locations"]
        Bronze[("Bronze Delta")]
        Silver[("Silver Delta")]
        Quarantine[("Quarantine Delta")]
        Gold[("Gold Delta")]
        SQL["Databricks SQL"]
        Consumer["Power BI / analysts"]
        Audit[("Run audit + watermarks")]
    end

    subgraph Delivery["Secure delivery - target design"]
        Git["GitHub repository"]
        CI["CI tests<br/>lint + unit/integration"]
        Bundle["Databricks Asset Bundle<br/>validate + deploy"]
        Dev["Development workspace"]
        Approval["Protected environment<br/>approval gate"]
        Prod["Production workspace"]
    end

    Source --> ADF --> Landing
    Landing --> DBX
    DBX -. "governed access" .-> UC
    DBX --> Bronze --> Silver
    Silver --> Quarantine
    Silver --> Gold --> SQL --> Consumer
    DBX --> Audit
    Git --> CI --> Bundle --> Dev --> Approval --> Prod
    Bundle -. "release configuration" .-> DBX
```

This diagram is a target, not a record of provisioned services. The currently verified Databricks Free Edition architecture is in [Solution Architecture](02_architecture.md).

## Data layout and access

Suggested ADLS Gen2 layout:

```text
abfss://<container>@<storage-account>.dfs.core.windows.net/retail/
  landing/<source>/<ingest_date>/
  bronze/<table>/
  silver/<table>/
  quarantine/<table>/
  gold/<table>/
  checkpoints/<pipeline>/
```

Use a Unity Catalog external location backed by a storage credential. Prefer a managed identity or organization-approved service principal with least-privilege access. Separate environments and avoid shared write access to production paths. Do not place account keys, personal access tokens, or client secrets in notebooks, YAML, logs, or Git.

## Orchestration contract

ADF can read source metadata, select a dataset, and invoke a Databricks job with explicit parameters. A candidate parameter set is:

| Parameter | Purpose |
|---|---|
| `environment` | Selects environment configuration; not a secret |
| `source_name` | Dataset identifier from the source contract |
| `source_path` | Immutable landing path for the input batch |
| `target_catalog` / `target_schema` | Isolates environment output |
| `load_type` | Full initialization or incremental processing |
| `watermark_column` | Source update timestamp for incremental selection |
| `run_id` | Correlates orchestration, audit, and source metadata |

Recommended orchestration sequence:

1. Validate source arrival, schema, and batch identity.
2. Create a run ID and read the last successful watermark.
3. Run Bronze ingestion and the configured Silver transformation.
4. Retain rejected rows in quarantine and fail the run on unexpected pipeline errors.
5. Update the watermark only after target writes and reconciliation checks succeed.
6. Rebuild or incrementally refresh Gold according to the agreed serving contract.
7. Record status and counts; emit a failure notification with a run ID and safe error summary.

Retries must be idempotent at the Silver/Gold boundary. Bronze is intentionally append-oriented, so orchestration should identify and trace each source batch rather than assume that a repeated Bronze load is a no-op.

## CI and release gates

### Implemented in this repository

- GitHub Actions runs the PySpark/Delta test suite on pushes and pull requests to `main`.
- `azure-pipelines.yml` provides the equivalent test-only Azure Pipelines template.
- Neither workflow deploys a workspace, job, storage credential, or Azure resource.

### Target release flow

1. Run format, static analysis, and tests for each pull request.
2. Validate the Databricks Asset Bundle against the target workspace configuration.
3. Deploy to a development workspace using a short-lived federated identity where supported.
4. Run a small integration smoke test against non-production data and verify audit/watermark behavior.
5. Require a protected-environment approval before production deployment.
6. Record the deployed Git revision, bundle target, job run ID, and rollback procedure.

Keep environment-specific resource IDs in protected variables or configuration. Keep secrets in the approved secret manager, not in pipeline YAML. Restrict CI permissions and scope deployment identities to the minimum resource set.

## Operational guardrails

- **Data governance:** document owner, retention, access groups, and classification for each source and layer.
- **Quality:** gate downstream publishing on required schema, rejection thresholds, referential checks, and reconciliation.
- **Reliability:** define timeout, retry, concurrency, and backfill behavior; do not advance watermarks on partial failure.
- **Observability:** correlate ADF activity, Databricks job, pipeline audit, and source batch with `run_id`.
- **Cost:** use job compute sized to observed workload; keep development schedules disabled by default; measure before optimizing.
- **Recovery:** document replay/backfill steps and verify that a failed Gold build can be rerun without corrupting Silver history.

## Prerequisites before implementation

- Authorized Azure subscription and approved resource naming/network standards.
- ADLS Gen2 account/container and Unity Catalog storage credential/external location.
- Azure Data Factory and Azure Databricks workspace with supported identity integration.
- Non-production and production workspace targets plus owners/approvers.
- Organization-approved CI service connection or federated identity and protected secrets/configuration.
- A deployment and rollback plan tested against non-production resources.

Until these prerequisites exist and the deployment is executed, describe Phase 6 as architecture and CI/CD design only.
