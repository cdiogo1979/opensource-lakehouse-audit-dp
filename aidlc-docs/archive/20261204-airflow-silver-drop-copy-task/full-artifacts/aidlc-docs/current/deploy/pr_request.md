# airflow: drop copy_task from the silver tables

## Problem
In the Airflow audit, `copy_task` names this product's own loader (`audit-<branch>-airflow_audit.airflow_audit_brz_load`), not the run or task a row describes. It has one value per environment. The loader's runs are already rows of `airflow_dag_run` and `airflow_task_attempt`. Rows loaded before 2026-12-02 say `bronze_ingestion`. In silver the column is confusing and carries no information.

## Solution
- The silver tables `airflow_dag_run`, `airflow_task_attempt` and `airflow_audit_log` no longer have `copy_task`.
- Existing tables migrate by themselves. Before merging, each silver run drops any retired column a table still has (`RETIRED_SILVER_COLUMNS`, new rule AR-22). This is an Iceberg metadata change, in the same run as the code change, so no run sees a mismatch.
- Bronze keeps `copy_task`.
- Other sources are unchanged.

## Main changes
- `notebooks/common/airflow_audit.py`: the silver copy columns, the row builders, `RETIRED_SILVER_COLUMNS`.
- `notebooks/workload/airflow/silver/silver_processing.py`: `drop_retired_columns`, called after `CREATE TABLE IF NOT EXISTS`. The title cell is updated.
- `semantic_models/airflow/airflow.yml`: the three hidden `copy_task` fields are removed, and the instruction text is fixed.
- README: the Airflow silver tables, the `copy_task` paragraph, the joins table.
- Tests: unit tests, and a Spark Iceberg test of migrating a table with the old schema.

## Verification
- 541 unit tests;
- 16 Spark tests in the platform image;
- code quality;
- the Ossie validator.

All pass.

## Rollout
No manual step. After the merge to `uat`, the next hourly `audit-uat-airflow_audit` run drops the column. Its silver log shows `"dropped_columns": ["copy_task"]` for each source. Then the promotion PR to `main` does the same in prod.

Check with:

```sql
DESCRIBE lakehouse_uat.audit_lhuat.airflow_dag_run;
```

## Risks
- **The dropped values are lost.** They were constant per environment, or `bronze_ingestion`, so nothing of value goes. Bronze still has them.
- **Queries that select `copy_task` from Airflow silver will fail.** None of the product's views or models use it.
