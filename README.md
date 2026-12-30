# Retail Data Engineering Platform

End-to-end e-commerce lakehouse using Azure Databricks, PySpark, Delta Lake and Databricks SQL.

> **Environment:** Build the core project in Databricks Free Edition first. ADF, ADLS Gen2 and Azure DevOps are an optional integration stage requiring appropriate Azure resources and permissions.

## Business problem
An online retailer receives customer, product, order and payment data. It needs trusted, repeatable pipelines and analytics for revenue, order trends, product performance and customer behavior.

## Architecture
```text
CSV / JSON sources
       |
       v
Bronze Delta (raw + traceability)
       |
       v
Silver Delta (clean + validated + deduplicated)
       |
       v
Gold Delta (facts, dimensions, KPIs)
       |
       v
Databricks SQL / Power BI
```

## Repository layout
```text
├── README.md
├── TRACKER.md
├── CHANGELOG.md
├── docs/       # requirements, architecture, setup, data contracts, design, testing
├── config/     # example source configuration
├── src/        # readable PySpark starter modules
├── sql/        # analytical SQL
└── data/       # sample-data instructions
```

## Build sequence
1. Read business requirements, architecture and setup docs.
2. Prepare the five synthetic customers, products, orders, order-items and payments CSV files.
3. Run [`notebooks/01_bronze_ingestion.py`](notebooks/01_bronze_ingestion.py) in the Databricks Git folder to append the five CSV sources to isolated `bronze_*_starter` Delta tables with source metadata.
4. Run [`notebooks/02_silver_quality.py`](notebooks/02_silver_quality.py) once to initialize typed, deduplicated Silver tables, quarantine outputs, watermarks and the customer SCD2 dimension.
5. Run [`notebooks/03_incremental_scd2.py`](notebooks/03_incremental_scd2.py) for subsequent overlap-window loads and idempotent Delta MERGE processing.
6. Run [`notebooks/04_gold_analytics.py`](notebooks/04_gold_analytics.py) to rebuild currency-aware daily sales, customer, and product metrics.
7. Run [`notebooks/05_phase24_verification.py`](notebooks/05_phase24_verification.py) to check quarantine, SCD2, watermarks, replay stability and Gold reconciliation.
8. After syncing the audited pipeline code, run `03_incremental_scd2.py` and `04_gold_analytics.py` once to create fresh Silver/Gold audit records; then run [`notebooks/06_phase5_operations.py`](notebooks/06_phase5_operations.py) for audit, file-layout and execution-plan evidence.
9. Run the four examples in [`sql/gold_metrics.sql`](sql/gold_metrics.sql) after the Gold tables exist.
10. Run `python -m pytest -q` in CI; local PySpark tests require Java 17 or newer. The GitHub Actions workflow provisions Java and Python for you.
11. Update `TRACKER.md` with verified results; do not treat optional Azure design documents as an Azure deployment.

## Portfolio definition of done
- All five sources have documented contracts.
- Bronze ingestion preserves source traceability.
- Silver quality checks and quarantine work.
- Incremental reruns do not create duplicate business records.
- Customer history is maintained with SCD Type 2.
- Gold metrics reconcile with Silver.
- Automated tests, architecture, verified execution results and run instructions are committed.
- Tracker reflects actual completion.

## Important
Do not claim millions of records, production deployment, real-time processing, measured performance gains, ADF or ADLS integration unless you actually implement and verify them. Use synthetic data only.
