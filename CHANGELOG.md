# Changelog

## 0.6.0 — Phase 6 architecture and portfolio presentation
- Added a GitHub-rendered Medallion architecture diagram and a separate Azure target design.
- Documented the Phase 6 data plane, orchestration contract, identity boundary, CI/CD gates, and deployment prerequisites.
- Reworked the README around the implemented capabilities, verified Databricks evidence, test commands, and honest deployment scope.

## 0.5.0 — Auditing, CI and portfolio delivery
- Added Delta run-audit records for Silver and Gold success/failure outcomes.
- Added GitHub Actions and Azure Pipelines validation templates, plus executable Gold SQL tests.
- Completed Azure integration guidance and project-specific interview/resume materials.

## 0.4.0 — Silver, incremental processing, SCD2 and Gold
- Added typed validation, deterministic deduplication, referential checks and row-level quarantine for all five sources.
- Added overlap-window Delta upserts, persisted watermarks and customer SCD Type 2 history.
- Added daily sales, customer, and currency-aware product aggregates with Databricks notebooks and SQL.
- Added focused transformation, merge, SCD2, and metric tests.

## 0.3.0 — Bronze ingestion implementation
- Added reusable CSV-to-Bronze ingestion with required-column validation.
- Added source file, ingestion timestamp and run identifier metadata.
- Added local pytest coverage for metadata and replay behavior.
- Documented append-oriented Bronze replay semantics.

## 0.2.0 — Synthetic data and source configuration
- Added synthetic customers, products, orders, order items and payments CSV files.
- Included controlled bad references and negative order totals for quarantine testing.
- Added order_items to the source configuration for product-level metrics.

## 0.1.0 — Initial project scaffold
- Added requirements, architecture, setup, source contracts and implementation guides.
- Added Markdown progress tracker.
- Added readable PySpark starter modules and SQL examples.
- Documented Free Edition-first development and optional Azure integration.
