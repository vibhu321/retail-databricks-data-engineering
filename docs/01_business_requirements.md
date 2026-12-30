# 1. Business Requirements

## Business context
A fictional online retailer receives customer, product, order and payment data. Analysts need consistent reporting on revenue, order trends, product performance and customer behavior.

## Goals
1. Create a maintainable lakehouse using Medallion Architecture.
2. Preserve raw source data for traceability.
3. Standardize and validate data before analytics.
4. Track changes to customer attributes over time.
5. Publish reusable Gold datasets.
6. Make pipeline runs observable and safe to rerun.

## In scope
Batch CSV/JSON ingestion; Bronze/Silver/Gold Delta tables; full and incremental loads; Delta MERGE; SCD Type 2; quality checks; quarantine; audit logging; reconciliation; Databricks SQL; optional Azure deployment design.

## Out of scope for version 1
Real payment processing, real personal/cardholder information, production fraud detection, guaranteed real-time streaming, and unverified enterprise-scale claims.

## Business questions
- What are daily/monthly sales?
- How many orders are completed or cancelled?
- Which products generate the most revenue?
- What is average order value?
- Which customers are repeat purchasers?
- How do sales vary by country/region?

## Functional requirements
| ID | Requirement |
|---|---|
| FR-01 | Ingest customers, products, orders and payments |
| FR-02 | Retain source file and ingestion timestamp |
| FR-03 | Validate required fields and data types |
| FR-04 | Deduplicate using documented business keys |
| FR-05 | Quarantine invalid records with reasons |
| FR-06 | Support incremental order processing |
| FR-07 | Maintain customer history with SCD Type 2 |
| FR-08 | Publish Gold analytics tables |
| FR-09 | Capture run-level audit information |
| FR-10 | Make transformations repeatable and testable |

## Non-functional requirements
Readable modular code; no secrets in Git; deterministic keys; safe reruns; clear failures; source-to-target reconciliation; performance decisions backed by measurements.
