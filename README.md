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
2. Prepare small synthetic customers, products, orders and payments CSV files.
3. Implement Bronze ingestion and source metadata.
4. Build Silver cleansing, validation, deduplication and quarantine.
5. Add incremental loading, Delta MERGE and SCD Type 2.
6. Build Gold metrics and Databricks SQL queries.
7. Add tests, audit logging, operational guidance and optional Azure integration.
8. Update `TRACKER.md` after each work session.

## Portfolio definition of done
- All four sources have documented contracts.
- Bronze ingestion preserves source traceability.
- Silver quality checks and quarantine work.
- Incremental reruns do not create duplicate business records.
- Customer history is maintained with SCD Type 2.
- Gold metrics reconcile with Silver.
- Tests, architecture, screenshots and run instructions are committed.
- Tracker reflects actual completion.

## Important
Do not claim millions of records, production deployment, real-time processing, measured performance gains, ADF or ADLS integration unless you actually implement and verify them. Use synthetic data only.
