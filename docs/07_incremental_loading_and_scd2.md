# 7. Incremental Loading and SCD Type 2

## Watermark strategy
Use source-managed `updated_at`. The starter pipeline stores dataset name, last successful
watermark, and update timestamp in `pipeline_watermarks_starter`.

Read an inclusive one-day overlap before the last successful watermark, then deduplicate and merge.
Advance each dataset's watermark only after its Silver, quarantine, and customer-history writes
succeed. Older source versions are ignored by the target merge; overlap handles late arrivals within
the configured window.

## Delta MERGE example
```sql
MERGE INTO silver_orders_starter AS target
USING staged_orders AS source
ON target.order_id = source.order_id
WHEN MATCHED AND (
  source.updated_at > target.updated_at OR
  (source.updated_at = target.updated_at AND source.record_hash <> target.record_hash)
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```
The PySpark implementation lists target columns explicitly. The `record_hash` excludes traceability
metadata, so replaying the same Bronze record does not appear as a business change. Deletes are not
inferred from these append-only CSV snapshots.

## SCD Type 2 columns
`customer_id`, tracked attributes, `effective_start_timestamp`, `effective_end_timestamp`, `is_current`, `record_hash`.

When a tracked attribute changes:
1. Expire the current version.
2. Insert a new current version.
3. Retain the previous version.

## Test
Initial C101 city=Delhi/current=true. New source city=Pune. Expected: Delhi row expires; Pune row is current; exactly one current row exists.

A staged/two-step Delta merge pattern may be required. Test reruns to prevent duplicate history rows.

The starter `dim_customer_starter` expires a current version when a newer source update changes a
tracked attribute. Same-timestamp corrections update the current version in place because they do
not establish a reliable new temporal boundary. Replaying an identical change does not add another
history row.
