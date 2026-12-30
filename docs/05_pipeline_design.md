# 5. Pipeline Design

## Execution order
1. Validate paths and required columns.
2. Ingest sources into Bronze.
3. Clean and validate in Silver.
4. Write invalid records to quarantine.
5. Apply incremental merge logic.
6. Build dimensions and facts.
7. Build Gold aggregates.
8. Reconcile counts and totals.
9. Record audit status.

## Bronze metadata
Retain source columns plus `ingestion_timestamp`, `source_file` and optionally `run_id`.
Set `source_file` from the input path supplied to the reader; Unity Catalog does not support
Spark's `input_file_name()` expression.

## Run audit fields
Pipeline run ID, pipeline name, mode, start/end timestamps, processed input/output and
quarantine counts, status, and exception type. Raw exception text is deliberately excluded
from the audit table; the original exception is still raised to the notebook/job caller.

## Full versus incremental
Full load reads the full snapshot and rebuilds/replaces a target in a controlled manner. Incremental load reads new or changed records using a reliable source watermark and merges by stable business key.

Persist the watermark only after the target write succeeds. Consider equal timestamps, late updates and source deletes.

## Idempotency
Reprocessing the same input must not create duplicate business records. Test this with repeated runs.

## Bronze replay behavior
Bronze ingestion is append-oriented to preserve source traceability. Reprocessing the same file may
add another bronze copy, so it must not be interpreted as a business-row rerun. Silver processing
must deduplicate on documented business keys and retain `run_id` for traceability.

## Silver and incremental execution
Run `notebooks/02_silver_quality.py` once to initialize the isolated Silver and quarantine tables,
the customer SCD2 dimension, and source watermarks from the complete Bronze snapshots. It writes
only `_starter` tables. Use `notebooks/03_incremental_scd2.py` afterward; it reads a one-day overlap,
deduplicates source changes, merges by business key, and advances each dataset watermark after its
Silver, quarantine, and customer-history writes succeed.

Invalid rows retain all source columns and a semicolon-separated rejection reason in the matching
`quarantine_<dataset>_starter` table. Replaying a Bronze run does not duplicate quarantine rows.
Watermarks are stored in `pipeline_watermarks_starter`. A failed target write does not advance that
dataset's watermark, so a later run can safely retry.

The `full` mode replaces only the project's `_starter` outputs, including customer history. Use it
for initial setup or a deliberate rebuild; use incremental mode to preserve SCD2 history.
