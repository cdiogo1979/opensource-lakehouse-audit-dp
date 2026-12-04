# Build and Test Summary — `20261204-airflow-silver-drop-copy-task`

**Run:** 2026-12-04, on branch `airflow-silver-drop-copy-task`.

| Check | Command | Result |
|---|---|---|
| Unit tests | `.venv/bin/python -m pytest -q` | 541 passed, 1 skipped |
| Spark tests, in the platform's Spark 3.5.9 and Iceberg 1.10.2 image | `scripts/verify/spark-tests.sh` | 16 passed, including the new `test_airflow_retired_columns_spark.py` |
| Code quality (Black, Ruff, Flake8, Bandit) | `scripts/code_quality.sh all` | PASS |
| Ossie validator | `validation/validate.py semantic_models/airflow/airflow.yml` (apache/ossie 43b84be) | PASSED |

## What the tests cover
- **FR-1:**
  - the silver columns end in `payload, first_copied_at, loaded_at`, with no `copy_task`;
  - enriched rows have no `copy_task`;
  - `CREATE TABLE` and the upsert `MERGE` don't name it.
- **FR-2:**
  - `drop_retired_columns` issues `ALTER TABLE ... DROP COLUMN` only when the column is present (unit test);
  - on a real Iceberg table created with the old schema, it drops the column once, is a no-op the second time, and the next upsert merges a newer version without error (Spark test).
- **FR-3:** the bronze tests are unchanged and still require `copy_task` in bronze.
- **FR-4:** the Ossie validator and `tests/semantic_models` pass with the three fields removed.

## Not verified here
The migration of the real uat and prod tables. It happens on each environment's first hourly `airflow_audit` run after the merge. The user checks it with `DESCRIBE lakehouse_uat.audit_lhuat.airflow_dag_run`, and that run's silver log shows `dropped_columns`.
