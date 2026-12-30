# 10. Performance and Operations

## Performance workflow
1. Establish baseline on representative data.
2. Inspect Spark execution plan.
3. Check join types and data sizes.
4. Broadcast only genuinely small dimensions.
5. Avoid unnecessary shuffles and repeated scans.
6. Inspect file sizes and small-file behavior.
7. Partition only when query patterns and volume justify it.
8. Measure before and after each optimization.

## Delta maintenance
Depending on runtime support, evaluate `OPTIMIZE`, data skipping, clustering, `VACUUM` retention and partitioning. Do not partition small tables automatically; high-cardinality partitions can hurt performance.

## Operational metrics
Pipeline duration, input/output counts, inserted/updated/rejected counts, data freshness, failed runs and reconciliation status.

The Silver and Gold orchestrators append one row per run to
`<catalog>.<schema>.pipeline_audit_starter`. It records the run ID, pipeline, mode,
start/end timestamps, status, processed row counts, quarantine count, and failure type.
Raw exception messages are not persisted; the original exception remains visible to the
caller so logs do not accidentally retain credentials or sensitive source values.

## Scheduling
Use Databricks Jobs/Workflows if available. Define Bronze → Silver → Gold dependencies, retry policy and notifications where supported.

## Current sample-size decisions
The verified starter dataset has only single-digit row counts per source and output table.
No partitioning, `OPTIMIZE`, clustering, or broadcast hint is applied: those choices would
add overhead or encode assumptions unsupported by this sample. Revisit after measuring
representative production-sized data. The product metric joins order items to orders and
products; daily and customer metrics aggregate validated order headers, keeping currencies
separate rather than combining unlike amounts.

Run `notebooks/06_phase5_operations.py` after the latest audited Silver and Gold runs. It
captures `DESCRIBE DETAIL` file/size metrics, recent audit rows, currency totals, and the
formatted physical plan for the product metric. Until that notebook is executed in the
workspace, those runtime file and plan measurements remain pending.
