# AI-DLC State Tracking

## Project Information
- Project Type: Brownfield
- Start Date: 2026-11-30T10:01:23Z
- Current Stage: DEPLOY - production promotion
- Intent: Third source of the audit data product: Airflow jobs (DAG runs, task attempts, and Airflow's own audit log of user and API actions), for every product's DAGs, landed hourly as bronze, silver and masked gold views.
- Intent ID: 20261130-airflow-job-audit
- Previous Intent: aidlc-docs/archive/20261126-polaris-catalog-audit (closed)

## Workspace State
- **Existing Code**: Yes. Branch `airflow-job-audit` from `main` (`3373c58`). Subprojects `starrocks`, `polaris`.
- **Reverse Engineering Needed**: No (canonical knowledge current).
- **Related repository**: `opensource-lakehouse-infra` (a paired platform intent is likely: exposure of Airflow's metadata database).

### Probe P-1 (Airflow 3.3 metadata database, read-only, 2026-11-30T10:01:23Z)
1. Database `airflow` in `airflow-postgres` (Postgres 17.11), network `airflow-internal` only (StarRocks and Spark runs can't reach it).
2. Tables of interest: `dag_run` (dag_id, run_id, run_type, triggered_by, triggering_user_name, state, queued/start/end, logical_date, conf jsonb, bundle_version, ...), `task_instance` (uuid id, dag_id, run_id, task_id, map_index, try_number, state, start/end, duration, operator, hostname, executor, retry_reason, ...), `task_instance_history` (earlier tries), `log` (Airflow's audit log: dttm, event, dag_id, task_id, run_id, owner, extra).
3. Volume since 2026-10-31: dag_run 258, task_instance 2,149, task_instance_history 183, log 5,067 (events: task states, `cli_*` commands, `state mismatch`, `heartbeat timeout`, UI actions).
4. Triggers: scheduled (TIMETABLE, no user), manual CLI and UI (with `triggering_user_name`).
5. Sensitivity: CLI passwords are masked by Airflow (`'--password', '********'`); `dag_run.conf` (trigger-time task arguments) is set on 11 runs and can hold values. Airflow keeps metadata indefinitely (no `db clean` configured).
6. DAG ids are `<product>-main|uat-<workflow>` for product DAGs (data product and environment derivable).

## Stage Progress
### INCEPTION PHASE
- [x] Workspace Detection
- [x] Reverse Engineering — SKIP
- [x] Requirements Analysis — approved 2026-11-30
- [x] User Stories — SKIP
- [x] Workflow Planning — `inception/plans/execution-plan.md`
- [x] Application Design — approved 2026-11-30 (platform exposure in paired infra intent 20261130-airflow-audit-exposure)
- [x] Units Generation — SKIP (one unit `airflow`)
### CONSTRUCTION PHASE
- [x] Functional Design — approved 2026-11-30 (`construction/airflow/functional-design/`)
- [x] NFR Requirements, NFR Design, Infrastructure Design — SKIP
- [x] Code Generation — approved 2026-11-30 (`construction/airflow/code/summary.md`)
- [x] Build and Test — passed in uat 2026-11-30 (`construction/build-and-test/build-and-test-summary.md`); production after promotion
### DEPLOY PHASE
- [x] Deploy handoff — PRs #10, #11, #12 merged; production loaded 2026-11-30 15:04Z

## Extension Configuration
| Extension | Enabled | Decided At |
|---|---|---|
| Security Baseline | Yes | Requirements Analysis |
| Resiliency Baseline | No (PoC) | Requirements Analysis |
| Property-Based Testing | Partial | Requirements Analysis |

## Intent Lifecycle
<!-- intent-lifecycle:start -->
```json
{
  "archive": "aidlc-docs/archive/20261130-airflow-job-audit",
  "current_stage": "DEPLOY - Deploy",
  "intent_id": "20261130-airflow-job-audit",
  "name": "Airflow Job Audit",
  "previous_intent": "aidlc-docs/archive/20261126-polaris-catalog-audit",
  "status": "CLOSED",
  "summary": "aidlc-docs/archive/20261130-airflow-job-audit/intent-summary.md"
}
```
<!-- intent-lifecycle:end -->
