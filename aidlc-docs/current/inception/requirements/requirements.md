# Requirements — Airflow Job Audit

Intent `20261130-airflow-job-audit`. Depth: **Standard**. Answers: [requirement-verification-questions.md](requirement-verification-questions.md) (Q1–Q6 A; Security yes, Resiliency no, PBT Partial). Probe P-1: `aidlc-state.md`.

## Intent analysis
| Item | Value |
|---|---|
| User request | "start a new aidlc intent (both on audit-dp and infra if needed) for the aiflow jobs" |
| Context | Third source of the `audit` product, after StarRocks queries and Polaris catalog activity: who ran which workload, when, how it ended |
| Request type | New feature (new subproject `airflow`) |
| Scope | This repository's `airflow` subproject; a paired platform intent in `opensource-lakehouse-infra` (exposure) |
| Complexity | Moderate (follows the Polaris pattern) |

## Functional requirements
### FR-1 Capture and exposure (platform, paired intent) (Q3:A)
- FR-1.1 Read-only views in Airflow's metadata database (schema `audit_export`): DAG runs, task instances, task-instance history, the audit log; every column useful for audit, excluding binary and internal columns (for example `executor_config`, `context_carrier`, `next_kwargs`).
- FR-1.2 A login that can read only those views, TLS only; a StarRocks JDBC catalog `airflow_audit` over it (the vendored PostgreSQL driver); `platform_sources.airflow_audit` (owner, developer, writer `read`; analyst `none`) in `audit.yaml`.
- FR-1.3 Airflow's metadata retention is unchanged (Q5:A).

### FR-2 Bronze (this repository)
- FR-2.1 New subproject `airflow`; one bronze table per source (runs, task attempts, task history, audit log), the source row as canonical JSON plus key, event time (UTC) and copy metadata, created by a `deploy/` notebook.
- FR-2.2 Pull from each source's watermark minus a lookback, on a column that grows with every change (rows are updated while a run progresses: a run is pulled again when it changes, see FR-3.2).
- FR-2.3 Every product's DAGs (Q2:A); every environment pulls the same stream (one Airflow).

### FR-3 Silver (this repository)
- FR-3.1 `airflow_dag_run`, `airflow_task_attempt` (current and earlier tries in one table), `airflow_audit_log`.
- FR-3.2 Runs and task attempts change state after the first pull: silver keeps the **latest** version of each run and attempt (upsert by key), unlike the insert-only sources; the audit log is insert-only.
- FR-3.3 Derived: data product and environment from the DAG id (`<product>-main|uat-<workflow>`; platform DAGs without product), workflow name, actor type of the triggering user (person, product writer, platform service, scheduler), duration and delay from schedule, failed flag.
- FR-3.4 `conf` kept in full in silver; its argument names extracted for gold (Q4:A).

### FR-4 Gold (Q6:A)
- FR-4.1 Runs per DAG and day (by state and run type: counts, duration, delay from schedule).
- FR-4.2 Task failures and retries per task and day.
- FR-4.3 Manual actions per user and day (triggers, clears, pauses, other UI/CLI/API actions).
- FR-4.4 Failed runs detail (no `conf` values; argument names only).

### FR-5 Access
- FR-5.1 The audit product's groups as today; analysts read only the views.

## Non-functional requirements
- NFR-1 Freshness: hourly, as the other sources (a separate workflow, at a minute that doesn't overlap the others).
- NFR-2 Correctness: no lost changes across re-runs and catch-up; one silver row per run and attempt holding its latest state; no duplicates in the audit log.
- NFR-3 Privacy: `conf` values and audit-log `extra` only in silver; gold never exposes them.
- NFR-4 Security (Security Baseline): least privilege (read-only login on the views, catalog grants to writer, owners, developers), TLS with verification, no credentials in this repository, inputs treated as data.
- NFR-5 Testing: example tests and Hypothesis properties for pure functions (PBT Partial); repository rules (AGENTS.md).

## Extensions
| Extension | Decision |
|---|---|
| Security Baseline | Yes |
| Resiliency Baseline | No (PoC) |
| Property-Based Testing | Partial |

## Dependencies and open points
- **D-1 Paired platform intent** (`opensource-lakehouse-infra`): FR-1 (views, TLS on `airflow-postgres` for the new login, catalog, grants, network path for the StarRocks FE and BE).
- **P-1 (resolved 2026-11-30, live)**: `updated_at` is set on every `dag_run`, `task_instance` and `task_instance_history` row and is at or after the end time of every finished one, so it is the watermark for runs, attempts and history; the audit log's `id` doesn't follow `dttm` strictly, so the log uses `dttm` minus the lookback, deduplicated by `id`.
- **P-2** Airflow 3.3 schema changes at upgrades: the views absorb them (dropped before an Airflow DB migration, as for Polaris).
