# 12. Interview Preparation

## 90-second project walkthrough
1. Business problem: fragmented retail data needed trusted analytics.
2. Architecture: source → Bronze → Silver → Gold.
3. Ingestion: full/incremental strategy.
4. Transformations: validation, deduplication and SCD2.
5. Reliability: audit, quarantine, reruns and failure handling.
6. Analytics: Gold metrics and reconciliation.
7. Trade-offs: Free Edition constraints and optional Azure extension.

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
