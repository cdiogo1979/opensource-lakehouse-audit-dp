# Build and Test Summary — Spark Lineage Audit (`20261202-spark-lineage-audit`)

## Local
- Unit and Hypothesis tests: 502 passed (Python 3.14 and the CI Python 3.10); `tests/spark/` 14 passed in the platform's Spark runtime image (`scripts/verify/spark-tests.sh`).
- Code quality (ruff, black, flake8, bandit) passes; the platform validator: 12 workflows, 16 views.
- Real-Spark runs (runtime image, local Iceberg catalog):
  - 701 real events: the DataFrame silver gives the same rows as the first (driver-side) implementation for all three tables; gold first run 64 tables and 860 columns; a no-op rerun merges nothing; an incremental rerun after a full silver re-merge is identical; reset (refuses another environment, empties six tables, one snapshot left) and fresh reload give identical tables.
  - A copy of the production bucket (2,851 events, 179 MB) with a 1 GB driver and 2 CPUs: run 885, dataset 5,297, column 278,440 rows.

## uat (2026-12-02)
- `audit-uat-lineage_deploy`, `audit-uat-lineage_audit` hourly; resets of `lineage` and `airflow` (the first lineage reset run was refused, nothing deleted: `task_args` wrapped twice; then succeeded) and fresh loads with `copy_task` = the Airflow task.
- TPC-H silver writes (`default-uat-tpch_medallion`, 3.1 minutes) record their bronze table and every column from bronze; the user saw table and column lineage in the gold tables.

## Production (2026-12-02)
- `audit-main-lineage_deploy`; the first `audit-main-lineage_audit` silver failed out of memory (events of up to 10.9 MB from the lineage bronze job's per-file inputs). Fixed by per-table event schemas and a join for column inputs (PR #19, #20) and, on the platform, the `LineageBucketInputs` transformer; runs since 18:45 succeed.
- `lakehouse.audit_lh.lineage_table_latest` and `lineage_column_latest` show the production TPC-H run of 18:58: every silver table with its bronze table, every column with its bronze column (`DIRECT IDENTITY`), loaded 19:05.
- The three `mv_lineage_*` views had a refresh start in the future and refreshed only when created; fixed in PR #21 (into uat; promotion pending at closure).

## Not covered
- Bronze jobs that build DataFrames from fetched or generated rows (starrocks, polaris, airflow pulls; TPC-H bronze) have no upstream lineage.
- Jupyter sessions were not exercised (the user: not relevant).
