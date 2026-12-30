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

## Run audit fields
Run ID, dataset, start/end timestamps, input/output counts, status and error message.

## Full versus incremental
Full load reads the full snapshot and rebuilds/replaces a target in a controlled manner. Incremental load reads new or changed records using a reliable source watermark and merges by stable business key.

Persist the watermark only after the target write succeeds. Consider equal timestamps, late updates and source deletes.

## Idempotency
Reprocessing the same input must not create duplicate business records. Test this with repeated runs.
