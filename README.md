# Retail Data Engineering Platform

[![Python and Delta tests](https://github.com/vibhu321/retail-databricks-data-engineering/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/vibhu321/retail-databricks-data-engineering/actions/workflows/tests.yml)

A portfolio-scale retail lakehouse built with **Azure Databricks, PySpark, Delta Lake, and SQL**. The repository demonstrates repeatable ingestion, data quality, incremental processing, customer history, analytics, and CI. It uses synthetic sample data and has been executed on Databricks Free Edition.

> **Scope:** The Databricks pipeline and CI checks are implemented and verified. ADLS Gen2, Azure Data Factory, and Azure deployment are a Phase 6 target design only; this repository does not claim a deployed Azure environment.

## What this project demonstrates

- **Bronze:** append-oriented Delta ingestion with source-file, ingestion-time, and run metadata.
- **Silver:** typed and deterministic transformations, referential checks, row-level quarantine, and persisted watermarks.
- **Incremental processing:** a one-day overlap window, idempotent Delta MERGE behavior, and explicit replay checks.
- **Customer history:** SCD Type 2 changes with deterministic handling of same-timestamp corrections and late events.
- **Gold:** currency-aware daily sales, customer metrics, and product performance aggregates.
- **Operations:** success/failure audit records, reconciliation checks, Delta file measurements, and a captured Spark/Photon physical plan.
- **CI:** GitHub Actions runs the test suite on pushes and pull requests using Python 3.10 and Java 17.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Versioned project inputs"]
        CSV["Five synthetic CSVs<br/>customers, products, orders,<br/>order items, payments"]
        Config["Source configuration<br/>and data contracts"]
    end

    subgraph Databricks["Databricks Free Edition - verified"]
        Bronze[("Bronze Delta<br/>append + traceability metadata")]
        SilverJob["Silver pipeline<br/>type, deduplicate, validate,<br/>overlap watermark + MERGE"]
        Silver[("Silver Delta<br/>trusted business records")]
        Quarantine[("Quarantine Delta<br/>rejection reasons + source rows")]
        Control[("Control tables<br/>watermarks + run audit")]
        CustomerHistory[("Customer dimension<br/>SCD Type 2 history")]
        GoldJob["Gold aggregation"]
        Gold[("Gold Delta<br/>daily sales, customer,<br/>product metrics")]
        SQL["Databricks SQL"]
        BI["Power BI (optional)"]
    end

    subgraph Delivery["Automated validation"]
        CI["GitHub Actions / Azure Pipelines"]
        Tests["PySpark + Delta tests<br/>and SQL metric checks"]
    end

    CSV --> Bronze
    Config -. "source contracts" .-> Bronze
    Bronze --> SilverJob
    SilverJob --> Silver
    SilverJob --> Quarantine
    SilverJob --> Control
    SilverJob --> CustomerHistory
    Silver --> GoldJob
    GoldJob --> Gold
    GoldJob --> Control
    Gold --> SQL --> BI
    CI --> Tests
```

The diagram describes the implemented Databricks path and test workflow. The optional Azure deployment target is documented separately in [Phase 6 Azure integration](docs/11_azure_integration.md). See the [detailed architecture](docs/02_architecture.md) for layer responsibilities and design boundaries.

## Verified execution snapshot

Latest-source Databricks runs on **2026-12-30**:

| Pipeline | Mode | Status | Input rows | Output rows | Run ID |
|---|---:|---|---:|---:|---|
| Silver | Incremental | `SUCCESS` | 10 | 7 | `379832fb-3fa0-4a6d-9d41-d73f820ea575` |
| Gold | Full rebuild | `SUCCESS` | 20 | 17 | `69a86ece-1f83-4dd3-baca-f9a30030cedb` |

Gold produced **7** daily-sales rows, **4** customer-metric rows, and **6** product-performance rows. Verified currency totals were CAD 34.00, EUR 59.90, GBP 69.98, and USD 125.48. The Phase 5 run captured file counts and sizes and a Photon-supported product plan with two broadcast hash joins. Detailed counts, audit evidence, and limitations are in [TRACKER.md](TRACKER.md).

## Run locally

Use Python 3.10 and Java 17 or newer for the PySpark/Delta test suite:

```powershell
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The [GitHub Actions workflow](.github/workflows/tests.yml) provisions Python and Java, so local Java installation is optional. The tests use small synthetic data; they are correctness checks, not a scale or performance benchmark.

## Run on Databricks

1. Review [setup](docs/03_setup_and_environment.md), [business requirements](docs/01_business_requirements.md), and the [data dictionary](docs/04_data_dictionary.md).
2. Upload the five sample CSVs to a supported workspace location or Unity Catalog volume.
3. Run `notebooks/01_bronze_ingestion.py` once to create the isolated `bronze_*_starter` inputs.
4. Run `notebooks/02_silver_quality.py` for initial Silver, quarantine, watermark, and SCD2 setup.
5. Use `notebooks/03_incremental_scd2.py` for incremental processing; do not rerun Bronze merely to replay Silver.
6. Run `notebooks/04_gold_analytics.py` after Silver, then `notebooks/05_phase24_verification.py` for replay and reconciliation checks.
7. Run `notebooks/06_phase5_operations.py` for audit, Delta file-layout, currency, and physical-plan evidence.
8. Run the examples in [`sql/gold_metrics.sql`](sql/gold_metrics.sql) after the Gold tables exist.

Notebook source-loading notes and Unity Catalog Serverless constraints are documented in the tracker. Use the `_starter` namespace so examples do not overwrite unrelated workspace tables.

## Repository map

```text
.
├── .github/workflows/       # Pull-request and push validation
├── config/                  # Example source configuration
├── data/                    # Small synthetic CSV inputs
├── docs/                    # Architecture, contracts, operations, Azure target design
├── notebooks/               # Ordered Databricks execution and verification notebooks
├── sql/                     # Gold analytics examples
├── src/
│   ├── bronze/              # Source ingestion
│   ├── silver/              # Validation, quarantine, incremental and SCD2 logic
│   ├── gold/                # Aggregate builders and orchestration
│   └── common/              # Shared validation and audit helpers
└── tests/                   # Transformation, replay, audit, and SQL checks
```

## Design and operational notes

- Invalid records are retained in quarantine with rejection reasons; failures are surfaced to the caller and recorded without storing raw exception text in audit rows.
- Watermarks advance only after the relevant writes succeed. Bronze remains append-oriented for traceability, so Bronze replay can add another source snapshot.
- Currencies remain separate in the Gold metrics; amounts are not combined across currencies.
- The sample is deliberately small. No large-scale throughput, cost, or performance improvement is claimed.
- Azure integration and deployment guidance is a design, not a claim that Azure services were provisioned or deployed.

## Documentation

- [Architecture](docs/02_architecture.md)
- [Data quality and error handling](docs/06_data_quality_and_error_handling.md)
- [Incremental loading and SCD2](docs/07_incremental_loading_and_scd2.md)
- [Gold layer and metric definitions](docs/08_gold_layer_and_metrics.md)
- [Testing strategy](docs/09_testing_strategy.md)
- [Performance and operations](docs/10_performance_and_operations.md)
- [Phase 6 Azure integration design](docs/11_azure_integration.md)
- [Interview walkthrough](docs/12_interview_prep.md)
- [Project tracker and execution evidence](TRACKER.md)
