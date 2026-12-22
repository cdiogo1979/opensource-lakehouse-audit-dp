# Application Design — `airflow` subproject (Airflow job audit)

Every Airflow DAG run, task try and audit log entry, for every product's workflows, landed twice a day in the `audit` product. Current since 2026-11-30; history: the [Airflow Job Audit intent archive](../../archive/20261130-airflow-job-audit/intent-summary.md). Functional design: [`functional-design/job-audit.md`](functional-design/job-audit.md). Platform side: `opensource-lakehouse-infra` intent `20261130-airflow-audit-exposure` (`docs/reference/airflow.md#audit-exposure`).

## Flow
```text
Airflow 3.3 metadata database --read-only views by the platform (every row; Airflow keeps its rows)-->
  StarRocks JDBC catalog airflow_audit.audit_export.{airflow_dag_runs, airflow_task_instances, airflow_task_instance_history, airflow_log}
  --airflow_audit at 09:35 and 21:35, task 1 bronze/bronze_ingestion.py (per source: changed since watermark - 30 min)--> airflow_dag_run_db_brz,
     airflow_task_instance_db_brz, airflow_task_history_db_brz, airflow_log_db_brz
  --task 2 silver/silver_processing.py (availableNow per source)--> airflow_dag_run, airflow_task_attempt (latest version, upsert),
     airflow_audit_log (insert-only)
  --views refresh at 09:45 and 21:45--> mv_airflow_run_day, _task_failure_day, _user_action_day, _failed_run (no argument values, extra, commands or hosts)
```

## Source contract (AD-1, owned by the platform)
Four Postgres views in Airflow's database, read as `airflow_audit_reader` over TLS (`verify-full`): the audit-relevant columns of `dag_run`, `task_instance`, `task_instance_history` and `log` (internal and binary columns left out), timestamps as UTC `timestamp` (StarRocks `DATETIME`), `jsonb` and uuids as text, `updated_at_ms` / `dttm_ms` epoch milliseconds. Reaching them needs `USAGE` on the catalog and `SELECT` on `audit_export` (`platform_sources.airflow_audit`). The platform drops and re-creates the views around each `start-airflow` (about a minute without them); an Airflow upgrade that changes a used column needs the view SQL and this contract updated together.

## Components
| Component | Location | Responsibility |
|---|---|---|
| Shared logic | `notebooks/common/airflow_audit.py` | Sources and contracts, view-row → bronze, DAG scope (`<product>-main\|uat-<workflow>`), actors, redaction of `conf`, `extra` and CLI commands, event categories, the four enrichers, latest version per key; reuses `audit_sql` (`actor_type`, `canonical_json`, `to_int`, `utc_naive`, `SECRET_KEY`) and `polaris_audit` (`redact_secrets`, `ms_to_utc`, `utc_to_ms`) unchanged |
| Bronze deploy | `deploy/deploy_bronze_tables.py`, workflow `airflow_deploy` (manual) | Creates or checks the four bronze tables; never alters |
| Bronze ingestion | `bronze/bronze_ingestion.py`, task `airflow_audit_brz_load` | Per source on its change column from watermark minus `lookback_minutes` (default 30); bronze keeps every version pulled |
| Silver | `silver/silver_processing.py`, task `airflow_audit_load` | Per source: `availableNow` stream, checkpoint `<checkpoint_path>/airflow/<source>` (two sources feed `airflow_task_attempt`), enrichment as a Python UDF (`airflow_audit.silver_row`) over the micro-batch DataFrame, latest per key by window, MERGE (upsert on the natural key with newer `updated_at`, `event_date` and `first_copied_at` write-once; log insert-only) |
| Gold | `materialized_views/airflow/*.sql` | Four twice-a-day views partitioned by `event_date`, reading silver only |

## Decisions
- **Latest version, not history**: runs and tries change while they run; silver keeps the latest (bronze keeps every version pulled, for reprocessing).
- **Partition set once**: a run's `event_date` is the day it was due; a try's is its first known time; updates never move rows.
- **Actors**: scheduled runs `scheduler`; Airflow's own users (`airflow`, `default`: CLI automation) `platform_service`; others by `audit_sql.actor_type`.
- **Privacy**: `conf` and `extra` kept in silver with secret-named values `***` (and values after secret CLI flags); gold shows argument names only, never values, `extra`, commands or hosts.
- **Tasks that never ran** (try 0) kept with `attempted = false`; gold counts them only as `upstream_failed`.
- **One stream for every environment** (one Airflow), every product's DAGs.
- **Semantic model:** `semantic_models/airflow/airflow.yml` (`audit_airflow`): runs (key `dag_run_id`, unique `dag_id, run_id`), task tries and the audit log, tries and log entries joined to runs on `dag_id, run_id` (log entries of runs Airflow deleted have no run); tries counted with `attempted`; 18 metrics; `conf`, `command`, `extra` and `payload` left out.

## Verified
2026-11-30: uat (278 runs, 2492 tries, 5227 log rows; one row per key; 0 mismatches against the source; the upsert of re-pulled runs) and production (285 runs, 2579 tries, 5400 log rows; 0 mismatches, 0 missing; no visible password); four views active in both. The first gold results showed `starrocks_audit` failing nearly every hour from 2026-11-27 to 2026-11-30 (follow-up).
