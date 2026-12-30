# 7. Incremental Loading and SCD Type 2

## Watermark strategy
Use a source-managed `updated_at` timestamp or monotonically increasing change sequence. Maintain dataset name, last successful watermark, current run watermark, status and updated timestamp.

Use an overlap window for late updates, then deduplicate and merge. Advance the watermark only after the target write succeeds.

## Delta MERGE example
```sql
MERGE INTO silver_orders AS target
USING staged_orders AS source
ON target.order_id = source.order_id
WHEN MATCHED AND source.updated_at > target.updated_at THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *
```
Ensure schemas align. In production, explicitly list columns and define delete handling.

## SCD Type 2 columns
`customer_id`, tracked attributes, `effective_start_timestamp`, `effective_end_timestamp`, `is_current`, `record_hash`.

When a tracked attribute changes:
1. Expire the current version.
2. Insert a new current version.
3. Retain the previous version.

## Test
Initial C101 city=Delhi/current=true. New source city=Pune. Expected: Delhi row expires; Pune row is current; exactly one current row exists.

A staged/two-step Delta merge pattern may be required. Test reruns to prevent duplicate history rows.
