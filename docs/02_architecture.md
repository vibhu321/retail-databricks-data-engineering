# 2. Solution Architecture

## Implemented and verified data path

```mermaid
flowchart TB
    subgraph Inputs["Synthetic project inputs"]
        C["customers.csv"]
        P["products.csv"]
        O["orders.csv"]
        I["order_items.csv"]
        Y["payments.csv"]
        S["Source contracts<br/>config/source_config.example.json"]
    end

    subgraph Workspace["Databricks Free Edition / Unity Catalog"]
        BI["01_bronze_ingestion.py"]
        B[("bronze_*_starter<br/>Append-oriented Delta")]
        SQ["02_silver_quality.py<br/>initialization"]
        INC["03_incremental_scd2.py<br/>one-day overlap + MERGE"]
        SV[("silver_*_starter<br/>typed, deduplicated")]
        Q[("quarantine_*_starter<br/>source row + rejection reason")]
        WM[("pipeline_watermarks_starter")]
        AUD[("pipeline_audit_starter")]
        DIM[("dim_customer_starter<br/>SCD Type 2")]
        G["04_gold_analytics.py"]
        GD[("agg_daily_sales_starter<br/>agg_customer_metrics_starter<br/>agg_product_performance_starter")]
        V["05_phase24_verification.py"]
        OPS["06_phase5_operations.py"]
        SQL["Databricks SQL"]
        PBI["Power BI (optional)"]
    end

    subgraph CI["Code validation (not deployment)"]
        GH["GitHub Actions"]
        AZ["Azure Pipelines"]
        T["PySpark + Delta tests"]
    end

    C --> BI
    P --> BI
    O --> BI
    I --> BI
    Y --> BI
    S -.-> BI
    BI --> B
    B --> SQ
    B --> INC
    SQ --> SV
    INC --> SV
    SQ --> Q
    INC --> Q
    SQ --> WM
    INC --> WM
    SQ --> DIM
    INC --> DIM
    SQ --> AUD
    INC --> AUD
    SV --> G
    G --> GD
    G --> AUD
    SV --> V
    GD --> V
    Q --> V
    WM --> V
    SV --> OPS
    GD --> OPS
    AUD --> OPS
    GD --> SQL --> PBI
    GH --> T
    AZ --> T
```

The CI workflows install Python 3.10 and Java 17, then run `python -m pytest -q`. They do not publish artifacts to a Databricks workspace or deploy cloud infrastructure.

## Medallion responsibilities

### Bronze

Retain source values and add ingestion metadata (`ingestion_timestamp`, `source_file`, and `run_id`). The implementation is append-oriented to preserve traceability; it does not promise business-row idempotency at this layer.

### Silver

Standardize types, deterministically deduplicate, validate required fields and domains, check references, and retain rejected records with a reason in quarantine. Incremental processing reads a one-day overlap and merges by stable business key. Watermarks advance only after the related writes succeed.

### Gold

Publish currency-aware daily sales, customer metrics, and product performance aggregates. Product metrics join order items to valid orders and products. Reconciliation checks compare the aggregate outputs against Silver.

## Implemented data objects

The project writes to isolated `_starter` objects in the `workspace.retail_lakehouse` schema:

- Bronze: five `bronze_*_starter` source tables.
- Silver: five `silver_*_starter` tables plus matching quarantine tables.
- Control: `pipeline_watermarks_starter` and `pipeline_audit_starter`.
- History: `dim_customer_starter` with effective-time intervals and a current-row indicator.
- Gold: `agg_daily_sales_starter`, `agg_customer_metrics_starter`, and `agg_product_performance_starter`.

The suffix avoids replacing unrelated workspace tables. See the [data dictionary](04_data_dictionary.md), [pipeline design](05_pipeline_design.md), and [metric definitions](08_gold_layer_and_metrics.md) for contracts and logic.

## Phase 6 deployment boundary

The optional Azure design (ADLS Gen2, Data Factory, Azure Databricks, Unity Catalog external locations, and gated CI/CD) is described in [Azure integration](11_azure_integration.md). It is not part of the verified Free Edition deployment. The design separates:

1. **Data plane:** source landing, Delta layers, quarantine, and SQL consumption.
2. **Control plane:** watermarks, run audit, orchestration, alerts, and deployment approvals.
3. **Identity boundary:** managed identity/service principal and Unity Catalog storage credentials; no storage key or token in source.

## Design principles

- Keep ingestion separate from business transformations.
- Preserve invalid data and surface failures; do not silently default bad input.
- Make replay behavior explicit and test idempotency at the Silver/Gold boundary.
- Keep currency totals separate.
- Measure plans and Delta files before applying layout optimizations.
- Keep target-cloud architecture distinct from deployed and verified components.
