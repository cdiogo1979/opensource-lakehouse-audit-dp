# Business Logic Model — `airflow`

Rules are `AR-n` ([business-rules.md](business-rules.md)). Entities: [domain-entities.md](domain-entities.md). Pattern: `aidlc-docs/knowledge/polaris/functional-design/catalog-audit.md`. Platform contract: AD-1 (live as `airflow_audit.audit_export.*` since 2026-11-30).

## F1 Sources (C1 `notebooks/common/airflow_audit.py`)
| Source | View | Id column | Watermark column (ms) | Bronze table | Silver table |
|---|---|---|---|---|---|
| `dag_run` | `airflow_dag_runs` | `id` | `updated_at_ms` | `airflow_dag_run_db_brz` | `airflow_dag_run` |
| `task_instance` | `airflow_task_instances` | `id` | `updated_at_ms` | `airflow_task_instance_db_brz` | `airflow_task_attempt` |
| `task_history` | `airflow_task_instance_history` | `task_instance_id` | `updated_at_ms` | `airflow_task_history_db_brz` | `airflow_task_attempt` |
| `audit_log` | `airflow_log` | `id` | `dttm_ms` | `airflow_log_db_brz` | `airflow_audit_log` |

The view name comes from config `airflow_audit_source` (default `airflow_audit.audit_export`), validated as `<catalog>.<database>` (AR-1).

## F2 Deploy (C2 `deploy/deploy_bronze_tables.py`, workflow `airflow_deploy`)
As Polaris. Each bronze table has `(<id> STRING, event_time TIMESTAMP, payload STRING, copied_at TIMESTAMP, copy_task STRING)`: Iceberg v2, Parquet, `days(event_time)`. It's created when missing; an existing table is checked and refused on mismatch (AR-2).

## F3 Bronze (C3 `bronze/bronze_ingestion.py`, task `airflow_audit_brz_load`)
For each source in turn (AR-3 to AR-5):
1. **Watermark:** `max(event_time)` of its bronze table (`None` when it's empty).
2. **Start point:** `since = watermark − lookback_minutes` (default 30, range 0–43200).
3. **Query:** `SELECT * FROM <view> WHERE <ms column> >= %s ORDER BY <ms column>`, or the whole view on the first run. It's read in chunks of 20000 through `lakehouse_starrocks.connect()`.
4. **Bronze row:** `(id, ms_to_utc(ms), canonical JSON of the row, copied_at, 'bronze_ingestion')`. A row without an id or ms is skipped and counted. A run or attempt that changed since the last pull comes again as a new bronze row (bronze keeps every version pulled).
5. **Failures:** one source's failure doesn't stop the others, and the run fails at the end. It logs one JSON record per source and a summary.

## F4 Silver (C4 `silver/silver_processing.py`, task `airflow_audit_load`)
One `availableNow` stream per **source**, with checkpoint `<checkpoint_path>/airflow/<source>`. Both task sources feed `airflow_task_attempt`. Each micro-batch is read on the driver in chunks of 20000 and goes through three steps.

1. **Enrich** (AR-6 to AR-14):
   - **`enrich_dag_run`:**
     - **Scope:** `parse_dag_id` gives `data_product`, `environment` (`main`→`prod`, `uat`→`uat`) and `workflow`.
     - **Trigger and actor:** `triggering_user`; `actor_type` (`run_actor`).
     - **State and timing:** `failed = state == 'failed'`; `duration_seconds = end − start`; `queue_seconds = start − queued_at`; `delay_seconds = start − run_after`, each only when both ends are known and the result isn't negative.
     - **Arguments:** `conf` redacted; `conf_argument_names` (sorted `task.argument` from `conf.task_args`, plus top-level keys other than `task_args`).
     - **Partition and copy:** `event_date = date(run_after)` (or `logical_date`, `created_at`, `updated_at` when it's missing); copy metadata.
   - **`enrich_task_attempt`** (`task_instance` and `task_history`):
     - **Identity:** the natural key, `task_instance_id` (`id` or `task_instance_id`), `source` (`current` or `history`).
     - **Scope:** as for runs.
     - **Tries:** `attempted = try_number > 0`; `failed = state == 'failed'`; `retried = try_number > 1`.
     - **Timing:** `duration_seconds` (the source's `duration`, or end − start).
     - **Partition:** `event_date = date(coalesce(scheduled_dttm, queued_dttm, start_date, updated_at))`.
   - **`enrich_audit_log`:**
     - **Category:** `event_category` — `task_state` (task-state words), `cli` (`cli_*`) or `user_action` (anything else).
     - **Scope and actor:** as for runs, when `dag_id` is set; `actor = owner`, `actor_type = log_actor(owner)`.
     - **Command and extra:** `command` = `full_command` from `extra` with secret flag values redacted, as text; `extra` redacted.
     - **Partition:** `event_date = date(dttm)`.
2. **Deduplicate within the chunk** (AR-15): one row per silver key, keeping the greatest `updated_at` (`latest_per_key`). The audit log keeps the first per `log_id`.
3. **Merge** (AR-16, AR-17):
   - **Runs and attempts:** `MERGE INTO t USING s ON <natural key> WHEN MATCHED AND (t.updated_at IS NULL OR s.updated_at > t.updated_at) THEN UPDATE SET <every column except the key, event_date and first_copied_at> WHEN NOT MATCHED THEN INSERT *`.
   - **Audit log:** insert-only on `log_id`.

The first run creates the silver tables, partitioned by `event_date`, format v2. One source's failure doesn't stop the others, and the run fails at the end.

## F5 Gold (C5 `materialized_views/airflow/`, refreshed hourly from 00:45)
All four are partitioned by `event_date` and read only silver.
- **`mv_airflow_run_day`:**
  - **Grain:** `event_date`, `data_product`, `environment`, `workflow`, `dag_id`, `run_type`, `actor_type`, `state`.
  - **Measures:** `runs`, `failed_runs`, `avg_duration_seconds`, `max_duration_seconds`, `avg_delay_seconds`, `max_delay_seconds`.
- **`mv_airflow_task_failure_day`:**
  - **Grain:** `event_date`, `data_product`, `environment`, `workflow`, `dag_id`, `task_id`.
  - **Measures:**
    - `attempts` (attempted), `failed_attempts`, `retried_attempts`;
    - `upstream_failed` (not attempted, state `upstream_failed`);
    - `max_try_number`, `avg_duration_seconds`.
- **`mv_airflow_user_action_day`:**
  - **Rows:** audit log rows other than `task_state`.
  - **Grain:** `event_date`, `actor`, `actor_type`, `event_category`, `event`, `data_product`, `environment`.
  - **Measures:** `actions`, `first_action_time`, `last_action_time`.
- **`mv_airflow_failed_run`:**
  - **Rows:** one per failed run.
  - **Columns:**
    - `event_date`, `dag_run_id`, `dag_id`, `data_product`, `environment`, `workflow`, `run_id`;
    - `run_type`, `triggered_by`, `triggering_user`, `actor_type`;
    - `start_date`, `end_date`, `duration_seconds`;
    - `conf_argument_names` (as text) and `failed_task_ids` (sorted, comma-joined, from failed attempts of the run).
  - **Never:** `conf` values or `extra`.

## F6 Workflows
- `workflows/airflow/airflow_audit.json`: schedule `35 * * * *`; tasks `airflow_audit_brz_load` → `airflow_audit_load`; `retries: 1`.
- `workflows/airflow/airflow_deploy.json`: manual; task `airflow_audit_brz_create`.

## Failure behavior
| Failure | Effect |
|---|---|
| Views absent (during `start-airflow`), catalog error | That bronze source fails and the run fails. The next run catches up from the unchanged watermark |
| Content oddities (bad JSON in `conf`/`extra`, unknown states, null times) | Never raise: null derived fields, raw text kept (redacted) |
| Silver table missing a source | Created on first run |
| Gold view before its silver table exists | Skipped by the platform's deploy (as Polaris) |
