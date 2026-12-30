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

For multiple rejection reasons, create explicit reason columns rather than a single boolean.

## Error strategy
- Fail fast for missing required columns or inaccessible paths.
- Quarantine row-level errors.
- Log technical exceptions with run ID and dataset.
- Never log secrets or sensitive values.
- Retry transient errors only.
- Fail the pipeline if a critical stage fails.
