# Intent Summary: Airflow Job Audit

## Intent
Airflow Job Audit (`20261130-airflow-job-audit`)

## Objective
Third source of the audit data product: Airflow DAG runs, task tries and the audit log of every product's workflows, landed hourly as bronze, silver (latest version of runs and tries) and gold views without argument values.

## Date
2026-11-30

## Scope
This repository's airflow subproject (bronze, silver, gold, workflows, configs, tests, README, AGENTS). Platform exposure in opensource-lakehouse-infra intent 20261130-airflow-audit-exposure (PR #6). PRs here: #10 (code into uat), #11 (uat verification), #12 (promotion to main).

## Units / workstreams
airflow (one unit), paired platform intent 20261130-airflow-audit-exposure

## Major requirements
- Runs, task tries (current and history) and the audit log of every product's DAGs (Q1:A, Q2:A), through platform views and a StarRocks JDBC catalog over a TLS-only read-only login (Q3:A); Airflow retention unchanged (Q5:A).
- Silver keeps the latest version of runs and tries (upsert) and the log insert-only; conf full in silver (secret-named values redacted), argument names in gold (Q4:A); four gold views (Q6:A).
- Security Baseline on; Resiliency off (PoC); PBT Partial.

## Architecture and design decisions
- AD-1: platform-owned views audit_export.airflow_dag_runs, airflow_task_instances, airflow_task_instance_history, airflow_log (UTC timestamps, jsonb/uuid as text, updated_at_ms/dttm_ms).
- Bronze per source pulled on its change column from watermark minus 30 minutes; bronze keeps every version.
- Silver upsert on the natural key with newer updated_at; event_date and first_copied_at write-once; checkpoints per source.
- Actors: scheduled -> scheduler; airflow/default -> platform_service; else audit_sql.actor_type. Try-0 tasks kept as not attempted.
- airflow_audit at :35, views at :45; manual airflow_deploy; new airflow_audit.py reusing audit_sql and polaris_audit helpers.

## Implementation decisions
- full_command parsed with ast.literal_eval (literals only); CLI values after secret-named flags redacted.
- Test loader in tests/airflow/airflow_testing.py (a uniquely named module) instead of conftest.
- MERGE UPDATE SET assigns every column except the key and the write-once columns.

## Deviations
- Checkpoint naming per source (<checkpoint_path>/airflow/<source>) instead of per target table, since two streams feed airflow_task_attempt; documented in AGENTS.md.
- The first scheduled load in uat and production started before the manual deploy created bronze; the task retry succeeded.
- Gold views were created by the next run of another workflow of the bundle (every DAG deploys the bundle's views), not by airflow_audit's own first run.
- The api_key name is not matched by the shared SECRET_KEY pattern; left for a cross-source follow-up.
- The new gold views surfaced starrocks_audit failing nearly every hour 2026-11-27 to 2026-11-30 (logs lost); follow-up.

## Verification
construction/build-and-test/build-and-test-summary.md: pytest 434 passed; ruff, black, flake8, bandit clean; platform validator OK. uat U-1 to U-9 (278 runs, 2492 tries, 5227 log rows; one row per key; 0 mismatches; upsert of re-pulled runs) and production (285 runs, 2579 tries, 5400 log rows; 0 mismatches, 0 missing; no visible password); four gold views active in uat; in production they deploy with the bundle's next run after silver exists (15:20Z), not yet observed at closure, which the user accepted ("consider it closed").

## Canonical documents updated
- aidlc-docs/knowledge/opensource-lakehouse/application-design.md
- aidlc-docs/knowledge/airflow/application-design.md
- aidlc-docs/knowledge/airflow/functional-design/job-audit.md

## Superseded decisions
- None recorded

## Archived artifacts
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/application-design/application-design.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-dependency.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-methods.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/application-design/components.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/application-design/services.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/plans/application-design-plan.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/plans/execution-plan.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirement-verification-questions.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/airflow/code/summary.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/airflow/functional-design/business-logic-model.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/airflow/functional-design/business-rules.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/airflow/functional-design/domain-entities.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/plans/airflow-code-generation-plan.md
- aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/aidlc-docs/current/construction/plans/airflow-functional-design-plan.md

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261130-airflow-job-audit/full-artifacts/`
