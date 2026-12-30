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

## Scheduling
Use Databricks Jobs/Workflows if available. Define Bronze → Silver → Gold dependencies, retry policy and notifications where supported.
