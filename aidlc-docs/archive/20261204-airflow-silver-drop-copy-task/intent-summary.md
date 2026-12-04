# Intent Summary: Airflow silver without copy_task

## Intent
Airflow silver without copy_task (`20261204-airflow-silver-drop-copy-task`)

## Objective
Remove copy_task from the Airflow audit's silver tables and semantic model, migrating existing tables without a manual step; bronze keeps it.

## Date
2026-12-04

## Scope
airflow subproject only: notebooks/common/airflow_audit.py, silver/silver_processing.py, semantic_models/airflow/airflow.yml, README, tests. StarRocks, Polaris and lineage silver keep copy_task; Airflow bronze unchanged.

## Units / workstreams
airflow silver

## Major requirements
- FR-1 Airflow silver tables without copy_task.
- FR-2 existing tables migrate without a manual step.
- FR-3 bronze keeps copy_task.
- FR-4 audit_airflow loses its three hidden copy_task fields.
- FR-5 README and knowledge updated.

## Architecture and design decisions
- D1 Airflow source only.
- D2 bronze keeps copy_task.
- D3 self-migrating silver run (AR-22) instead of an ops notebook.

## Implementation decisions
- RETIRED_SILVER_COLUMNS in notebooks/common/airflow_audit.py; drop_retired_columns reads spark.table(...).columns (metadata only) and runs ALTER TABLE DROP COLUMN after CREATE TABLE IF NOT EXISTS; the silver summary logs dropped_columns.

## Deviations
- None recorded

## Verification
construction/build-and-test/build-and-test-summary.md: 541 unit tests, 16 Spark tests (Iceberg migration of an old-schema table), code quality, Ossie validator. UAT run manual__2026-12-04T17:05:14 (bundle d5ea1e6) and prod run manual__2026-12-04T17:20:39 (bundle 3804bd1) both logged dropped_columns [copy_task] for airflow_dag_run, airflow_task_attempt and airflow_audit_log, with no failed sources.

## Canonical documents updated
- aidlc-docs/knowledge/airflow/functional-design/job-audit.md

## Superseded decisions
- Airflow silver copy metadata 'payload, first_copied_at, loaded_at, copy_task' (intent 20261130-airflow-job-audit) replaced by 'payload, first_copied_at, loaded_at'.

## Archived artifacts
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/aidlc-docs/current/inception/plans/execution-plan.md
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/aidlc-docs/current/deploy/pr_request.md
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/notebooks/common/airflow_audit.py
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/notebooks/workload/airflow/silver/silver_processing.py
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/semantic_models/airflow/airflow.yml
- aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/tests/spark/test_airflow_retired_columns_spark.py

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261204-airflow-silver-drop-copy-task/full-artifacts/`
