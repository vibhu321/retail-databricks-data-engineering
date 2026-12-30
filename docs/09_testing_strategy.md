# 9. Testing Strategy

## Test levels
1. Unit tests for helper functions and transformation rules.
2. Data quality tests for required fields, domains and uniqueness.
3. Integration tests for source reads and Delta writes.
4. Idempotency tests by running the same batch twice.
5. Reconciliation tests across source, Silver and Gold.
6. Failure tests for missing files, schema drift and malformed timestamps.

## Minimum cases
| Test | Input | Expected |
|---|---|---|
| Null order key | `order_id` null | Quarantined |
| Duplicate order | Same key twice | One deterministic winner |
| Negative total | `order_total=-5` | Quarantined unless documented refund |
| Unknown status | `UNKNOWN` | Quarantined |
| Unknown customer | Missing customer key | Referential check fails/quarantines |
| Changed customer | City changes | SCD2 old row expires/new row inserted |
| Same batch rerun | Reprocess same input | No duplicate target rows |
| Late update | Older update arrives later | Defined policy applied |

The repository tests live in `tests/`. Run them with `python -m pytest -q` on Python 3.10
and Java 17 or newer; `.github/workflows/tests.yml` provisions both on GitHub Actions.
The suite covers Bronze append replay, Silver validation/quarantine, incremental MERGE,
SCD2 corrections, Gold calculations, audit success/failure, and execution of the standalone
Gold SQL examples against test Delta tables.

Databricks run results are summarized in the [README execution snapshot](../README.md#verified-execution-snapshot).
Repeatable assertions live in the verification notebooks and automated tests; screenshots
are supplementary.
