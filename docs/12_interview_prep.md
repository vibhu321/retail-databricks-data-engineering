# 12. Interview Preparation

## 90-second project walkthrough
> I built a synthetic retail lakehouse in Databricks using PySpark, Delta Lake and SQL.
> Five source datasets land in append-oriented Bronze tables with run and source metadata.
> Silver normalizes and validates the data, quarantines invalid records with rejection
> reasons, and uses overlap-window Delta MERGE processing with persisted watermarks.
> Customer history uses SCD Type 2, including deterministic handling of same-timestamp
> corrections and older events. Gold publishes daily sales, customer, and product metrics,
> keeping currencies separate. I verified the Silver/quarantine counts, replay stability,
> watermarks, and exact Gold-to-Silver reconciliation in Databricks. Run auditing and
> repeatable CI tests are included. The sample is intentionally tiny, so I did not claim
> performance gains or production scale. ADLS/ADF deployment remains a documented extension,
> not an implemented Azure deployment.

## Questions to prepare
### Architecture
1. What is Medallion Architecture?
2. Why separate Bronze, Silver and Gold?
3. How would you handle schema evolution?
4. How would you design reusable ingestion?

### Spark / PySpark
5. Transformations versus actions?
6. What causes a shuffle?
7. `repartition` versus `coalesce`?
8. When use broadcast join?
9. How handle skew?
10. What is lazy evaluation?

### Delta Lake
11. What is Delta Lake?
12. What does ACID mean?
13. How does MERGE work?
14. What is time travel?
15. What are OPTIMIZE and VACUUM?

### Data engineering
16. Full versus incremental load?
17. How do watermarks work?
18. How handle late-arriving data?
19. What is idempotency?
20. SCD Type 1 versus Type 2?
21. How handle source deletes?

### Operations
22. How design audit logging?
23. What if Silver succeeds but Gold fails?
24. How reconcile source and target?
25. How orchestrate with ADF?

## Answer framework
Definition → why it matters → how this project uses it → trade-off/failure scenario.

Only describe implementation details you can demonstrate in the repository.

## Resume bullets supported by the repository
- Built a Databricks Medallion pipeline for five synthetic retail sources using PySpark and Delta Lake, with Bronze traceability, Silver validation/quarantine, and three Gold aggregates.
- Implemented overlap-window incremental MERGE, persisted watermarks, customer SCD Type 2 history, replay checks, and run-level audit records.
- Verified exact Silver/quarantine counts and zero-row-difference Gold reconciliation in Databricks; added automated Delta and SQL-example tests in CI.
- Documented ADLS Gen2, ADF, and Azure DevOps integration as an optional design; do not describe it as a deployed Azure solution.
