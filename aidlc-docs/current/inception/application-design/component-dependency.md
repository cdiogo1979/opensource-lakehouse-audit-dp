# Component Dependencies — Airflow Job Audit

```text
Airflow metadata DB --views (P1), TLS login (P2, P3), network (P4)--> StarRocks catalog airflow_audit (P5, P6)
  --C3 (:35)--> airflow_dag_run_db_brz, airflow_task_instance_db_brz, airflow_task_history_db_brz, airflow_log_db_brz
  --C4--> airflow_dag_run (upsert), airflow_task_attempt (upsert; current + history), airflow_audit_log (insert-only)
  --C5 (:45)--> mv_airflow_run_day, mv_airflow_task_failure_day, mv_airflow_user_action_day, mv_airflow_failed_run
```

## AD-1 Exposure contract (platform → product)
`airflow_audit.audit_export.<view>`; timestamps as UTC `timestamp` (no zone); `jsonb` as text; plus `updated_at_ms` (or `dttm_ms`) epoch milliseconds for the watermark.
| View | Source | Columns |
|---|---|---|
| `airflow_dag_runs` | `dag_run` | id, dag_id, run_id, run_type, triggered_by, triggering_user_name, state, queued_at, start_date, end_date, logical_date, run_after, data_interval_start, data_interval_end, conf, bundle_version, clear_number, backfill_id, created_at, updated_at, updated_at_ms |
| `airflow_task_instances` | `task_instance` | id, dag_id, run_id, task_id, map_index, try_number, max_tries, state, start_date, end_date, duration, operator, custom_operator_name, task_display_name, pool, queue, priority_weight, hostname, executor, queued_dttm, scheduled_dttm, retry_reason, updated_at, updated_at_ms |
| `airflow_task_instance_history` | `task_instance_history` | task_instance_id and the same columns |
| `airflow_log` | `log` | id, dttm, dttm_ms, dag_id, task_id, map_index, run_id, try_number, logical_date, event, owner, owner_display_name, extra |
Excluded: binary and internal columns (`executor_config`, `context_carrier`, `next_kwargs`, `span_status`, ...).

## AD-2 Bronze and silver
| Bronze | Key | Silver |
|---|---|---|
| `airflow_dag_run_db_brz` | `id` | `airflow_dag_run` (key `id`; upsert) |
| `airflow_task_instance_db_brz` | `id` | `airflow_task_attempt` (key `dag_id, run_id, task_id, map_index, try_number`; upsert) |
| `airflow_task_history_db_brz` | `task_instance_id` | (same) |
| `airflow_log_db_brz` | `id` | `airflow_audit_log` (key `id`; insert-only) |
Upserted tables are partitioned by a column set once at first insert (so an update never moves a row between partitions); details in Functional Design.
