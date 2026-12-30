# 6. Data Quality and Error Handling

## Quality dimensions
| Dimension | Example |
|---|---|
| Completeness | `order_id` is not null |
| Uniqueness | One current row per order key |
| Validity | Status belongs to allowed values |
| Consistency | Order total is non-negative |
| Referential integrity | Order customer exists |
| Timeliness | `updated_at` is within expected range |

## Example validation
```python
from pyspark.sql import functions as F

valid_condition = (
    F.col("order_id").isNotNull()
    & (F.trim(F.col("order_id")) != "")
    & F.col("customer_id").isNotNull()
    & F.col("order_total").isNotNull()
    & (F.col("order_total") >= 0)
)

valid_orders = orders_df.filter(valid_condition)
invalid_orders = orders_df.filter(~valid_condition)
```

The Silver transforms cast types and normalize strings before applying row-level checks. Each
quarantined record receives every failed rule as a semicolon-separated `rejection_reason`, including
missing keys, malformed timestamps or amounts, invalid status/currency values, and orphan references.
Duplicate business keys are resolved by latest `updated_at`, then latest Bronze ingestion timestamp,
run ID, and a stable payload hash.

The same checks are applied to customers, products, orders, payments, and order items. Orders must
reference a cleaned customer; payments must reference a cleaned order; order items must reference a
cleaned order and product.

## Error strategy
- Fail fast for missing required columns or inaccessible paths.
- Quarantine row-level errors.
- Record run ID, pipeline name, status, and exception class in the audit table without copying raw error text.
- Re-raise the original exception so Databricks Jobs and callers see the failure.
- Never log secrets or sensitive values.
- Retry transient errors only.
- Fail the pipeline if a critical stage fails.
