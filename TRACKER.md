# Project Progress Tracker

**Project:** Retail Data Engineering Platform  
**Environment:** Databricks Free Edition for core development  
**Status values:** Not started / In progress / Blocked / Done

## Current project status

- Current phase: Phase 0 – Environment Setup
- Completed: Environment verification, schema creation and synthetic dataset generation
- Pending: Bronze ingestion implementation and verification
- Platform: Databricks Free Edition
- Spark version: 4.2.0
- Catalog: workspace
- Schema: retail_lakehouse

## Overall phases

- [x] Phase 0 — Requirements and setup
- [ ] Phase 1 — Source data and Bronze
- [ ] Phase 2 — Silver transformations and data quality
- [ ] Phase 3 — Incremental processing and SCD Type 2
- [ ] Phase 4 — Gold analytics
- [ ] Phase 5 — Testing, optimization and operations
- [ ] Phase 6 — Optional Azure integration and CI/CD
- [ ] Phase 7 — GitHub and resume packaging

**Current phase:** Phase 0  
**Last updated:** 2026-12-30  
**Current blocker:** None recorded  
**Next task:** Confirm workspace setup and create project namespace.

## Detailed task tracker

| ID    | Task                           | Acceptance criteria                              | Status      |
| ----- | ------------------------------ | ------------------------------------------------ | ----------- |
| P0-01 | Review business requirements   | Scope and entities understood                    | Completed   |
| P0-02 | Confirm Databricks workspace   | Can create and run notebook                      | Completed   |
| P0-03 | Create project catalog/schema  | Project namespace exists                         | Completed   |
| P0-04 | Prepare synthetic CSV files    | Five files match data dictionary                 | Completed   |
| P1-01 | Define source configuration    | Source, format, key and target documented        | Completed   |
| P1-02 | Ingest customers               | Bronze table and row count verified              | Not started |
| P1-03 | Ingest products                | Bronze table and row count verified              | Not started |
| P1-04 | Ingest orders                  | Bronze table and row count verified              | Not started |
| P1-05 | Ingest payments                | Bronze table and row count verified              | Not started |
| P1-06 | Add ingestion metadata         | Source file and ingestion timestamp retained     | Not started |
| P1-07 | Test repeat ingestion          | Replay behavior documented                       | Not started |
| P2-01 | Clean customers                | Keys, types and duplicates handled               | Not started |
| P2-02 | Clean products                 | Invalid values and duplicates handled            | Not started |
| P2-03 | Clean orders                   | Types, nulls, domains and duplicates handled     | Not started |
| P2-04 | Clean payments                 | Types, nulls and duplicates handled              | Not started |
| P2-05 | Implement quarantine           | Invalid records retained with rejection reason   | Not started |
| P2-06 | Add referential checks         | Orphan references detected                       | Not started |
| P3-01 | Define watermark strategy      | Watermark and late-arrival policy documented     | Not started |
| P3-02 | Implement incremental orders   | New and changed records applied                  | Not started |
| P3-03 | Implement Delta MERGE          | Re-run does not duplicate business keys          | Not started |
| P3-04 | Implement customer SCD Type 2  | Old row expires, new current row inserted        | Not started |
| P3-05 | Test late-arriving updates     | Behavior documented and verified                 | Not started |
| P4-01 | Build daily sales aggregate    | Totals reconcile with Silver                     | Not started |
| P4-02 | Build product metrics          | Product metrics use order-line detail            | Not started |
| P4-03 | Build customer metrics         | Repeat and lifetime metrics verified             | Not started |
| P4-04 | Add SQL analytics              | Business questions answered by SQL               | Not started |
| P5-01 | Add transformation tests       | Positive and negative tests pass                 | Not started |
| P5-02 | Add reconciliation checks      | Counts and totals compared                       | Not started |
| P5-03 | Add audit logging              | Run status, counts and timestamps captured       | Not started |
| P5-04 | Add failure handling           | Errors logged and surfaced                       | Not started |
| P5-05 | Inspect Spark plans            | Join and aggregation choices explained           | Not started |
| P5-06 | Evaluate file layout           | Optimization decisions supported by measurements | Not started |
| P6-01 | Document ADLS Gen2 integration | Storage layout and access method documented      | Not started |
| P6-02 | Document ADF orchestration     | Parameters and dependencies documented           | Not started |
| P6-03 | Document Azure DevOps CI/CD    | Validation and deployment flow documented        | Not started |
| P7-01 | Add architecture diagram       | Diagram committed and readable                   | Not started |
| P7-02 | Add execution evidence         | Screenshots and test outputs safely committed    | Not started |
| P7-03 | Write resume bullets           | Every claim backed by implementation             | Not started |
| P7-04 | Practice project walkthrough   | Can explain design and trade-offs                | Not started |

## Work-session log

| Date       | Time spent  | Tasks worked on                                  | Outcome                                                                     | Next action              |
| ---------- | ----------- | ------------------------------------------------ | --------------------------------------------------------------------------- | ------------------------ |
| 2026-12-29 | [Your time] | Databricks environment setup and schema creation | Spark 4.2.0 verified; workspace catalog and retail_lakehouse schema created | Generate retail datasets |
| 2026-12-30 | Initial build session | Synthetic data and source configuration | Added five source datasets plus order-item configuration | Implement Bronze ingestion |

## Decisions and blockers

| Date       | Decision / blocker                                      | Resolution                                                                      |
| ---------- | ------------------------------------------------------- | ------------------------------------------------------------------------------- |
| YYYY-MM-DD | Example: external ADLS path unavailable in Free Edition | Use supported workspace storage for core build; document Azure stage separately |

## Evidence checklist

- [ ] Catalog/schema and table screenshots
- [ ] Bronze ingestion run and row counts
- [ ] Silver quality summary and quarantine example
- [ ] SCD Type 2 before/after example
- [ ] Gold SQL results
- [ ] Rerun/idempotency test
- [ ] Workflow run evidence, if supported
- [ ] Architecture diagram and Git commit history
- [ ] Databricks environment verification (Spark version and catalog)
