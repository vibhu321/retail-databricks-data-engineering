# 2. Solution Architecture

## Logical flow
```mermaid
flowchart TD
 A[Customers CSV] --> B[Bronze ingestion]
 C[Products CSV] --> B
 D[Orders CSV] --> B
 E[Payments CSV] --> B
 B --> F[(Bronze Delta)]
 F --> G[Validation and cleansing]
 G --> H[(Silver Delta)]
 H --> I[Business transformations]
 I --> J[(Gold Delta)]
 J --> K[Databricks SQL]
 K --> L[Power BI optional]
```

## Medallion responsibilities
### Bronze
Preserve source values; add `ingestion_timestamp`, `source_file` and optionally `run_id`; keep business transformation minimal; define append/overwrite/merge behavior.

### Silver
Standardize types and names; deduplicate using documented keys and ordering; validate required fields and domains; quarantine invalid records; validate references.

### Gold
Publish facts, dimensions and aggregates; define metric formulas centrally; reconcile outputs with Silver.

## Suggested model
- `dim_customer` — SCD Type 2 customer history.
- `dim_product` — product attributes.
- `fact_order` — order-level facts.
- `fact_payment` — payment events.
- `agg_daily_sales` — daily sales metrics.
- `agg_product_performance` — product metrics.
- `agg_customer_metrics` — customer metrics.

## Naming
Use lowercase `snake_case`, e.g. `bronze_orders`, `silver_orders`, `dim_customer`, `fact_order`, `agg_daily_sales`.

Choose a catalog/schema convention supported by your workspace. A single project schema with layer prefixes is acceptable for the Free Edition build.

The starter implementation appends `_starter` to all Silver, quarantine, watermark,
dimension, and Gold table names to avoid replacing unrelated workspace tables.

## Design principles
Separate ingestion and transformation; make writes idempotent where possible; never silently discard invalid data; document keys/watermarks/deduplication; measure before optimizing.
