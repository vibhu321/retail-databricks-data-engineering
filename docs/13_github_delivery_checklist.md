# 13. GitHub and Resume Delivery Checklist

## Repository quality
- [x] Clear repository name
- [x] README has project scope, architecture, stack, verified evidence and run instructions
- [x] GitHub-rendered Medallion diagram distinguishes implemented components
- [x] Phase 6 Azure target architecture is separated from deployed/verified components
- [x] Data dictionary and metric definitions complete
- [x] Code modular and consistently formatted
- [x] No credentials or access tokens committed
- [x] Synthetic sample data only
- [x] Tests and Databricks results included
- [x] Free Edition limitations documented
- [x] CI scope and Azure deployment prerequisites documented
- [x] Meaningful commit history

## Resume bullets
**Retail Data Engineering Platform | Azure Databricks, PySpark, Delta Lake, SQL**
- Built a Databricks Medallion pipeline for five synthetic retail sources, with Bronze traceability, Silver validation/quarantine, and three reconciled Gold aggregates.
- Implemented overlap-window Delta MERGE, persisted watermarks, deterministic SCD Type 2 customer history, and pipeline audit records.
- Verified replay stability and zero-row-difference Gold reconciliation in Databricks; added automated Delta and standalone SQL tests.
- Documented ADLS Gen2, ADF, and Azure DevOps integration as an optional design; no Azure deployment is claimed.

Keep the final bullet phrased as a design unless the optional Azure resources are provisioned and the deployment is executed.
