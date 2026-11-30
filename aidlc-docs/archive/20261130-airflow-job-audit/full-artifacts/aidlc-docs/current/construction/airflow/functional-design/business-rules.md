# Business Rules — `airflow`

| Id | Rule | Source |
|---|---|---|
| AR-1 | The source is `<airflow_audit_source>.<view>`; the config value must be two identifiers of letters, digits and `_` joined by `.` (default `airflow_audit.audit_export`) | AD-6, SECURITY-05 |
| AR-2 | Bronze tables follow `<id>, event_time, payload, copied_at, copy_task`, are append-only, and an existing table with other columns is never altered | FR-2.1 |
| AR-3 | Each source is pulled from its bronze watermark minus the lookback (default 30 min, 0–43200) on its ms column; the first run takes the whole view | FR-2.2, P-1 |
| AR-4 | A view row without an id or a whole-number ms value is skipped and counted, never written | FR-2.1 |
| AR-5 | Bronze keeps every version pulled (a changed run comes again) and is never deduplicated | FR-2.2 |
| AR-6 | `parse_dag_id`: `<product>-main-<workflow>` → (`product`, `prod`, `workflow`), `<product>-uat-<workflow>` → (`product`, `uat`, `workflow`), splitting at the first `-main-` or `-uat-` with a non-empty product (letters, digits, `_`, `-`) and workflow; anything else → (null, null, `dag_id`) | FR-3.3 |
| AR-7 | `run_actor`: `scheduler` when `run_type` is `scheduled` or `asset_triggered` (or `triggered_by` is `TIMETABLE`/`ASSET`); else `log_actor(triggering_user)` | FD Q1:A |
| AR-8 | `log_actor`: null, empty, `airflow` or `default` → `platform_service`; otherwise `audit_sql.actor_type` (`person`, `product_writer` for `srv-<product>-writer`, `platform_service` for other `srv-*`) | FD Q1:A |
| AR-9 | Durations are seconds (double) from UTC timestamps, set only when both ends are known and the difference is not negative | FR-3.3 |
| AR-10 | `conf` in silver: the parsed JSON with every secret-named key's value (`password`, `secret`, `token`, `access key`, `credential`, `private key`, any case) replaced by `***`, recursively, re-serialized canonically; unparseable text kept as is | FD Q2:A, FR-3.4 |
| AR-11 | `conf_argument_names`: sorted, distinct `task.argument` for each argument under `conf.task_args.<task>`, plus each other top-level key of `conf`; empty for empty or unparseable `conf`; never values | FR-3.4 |
| AR-12 | `event_category`: `task_state` for `running`, `success`, `failed`, `up_for_retry`, `up_for_reschedule`, `skipped`, `upstream_failed`, `queued`, `scheduled`, `removed`, `restarting`, `deferred`, `state mismatch`, `heartbeat timeout` and other events containing `timeout`; `cli` for `cli_*`; `user_action` otherwise | FR-4.3 |
| AR-13 | `command`: `extra.full_command` (a list or its text form) joined by spaces, with the value after any secret-named flag (`--password`, `--token`, `--secret`, `-p` is not treated as secret) and `key=value` pairs with secret-named keys replaced by `***`; `extra` redacted as AR-10 | FD Q2:A, SECURITY-03 |
| AR-14 | `event_date`: runs `date(run_after)` falling back to `logical_date`, `created_at`, `updated_at`; attempts `date(coalesce(scheduled_dttm, queued_dttm, start_date, updated_at))`; log `date(dttm)`; never null (rows without any of them are skipped and counted) | FD Q3:A |
| AR-15 | Within a chunk, one row per silver key: the greatest `updated_at` (ties: the later in the chunk); the log keeps the first `log_id` | AD Q1:A |
| AR-16 | Runs and attempts merge on the natural key only (`dag_run_id`; `dag_id, run_id, task_id, map_index, try_number`); a matched row is updated only when the incoming `updated_at` is greater (or the stored one is null); `event_date` and `first_copied_at` are never updated | AD Q1:A, FD Q3:A |
| AR-17 | The audit log is insert-only on `log_id`: retries, replays and lost checkpoints never duplicate or change rows | FR-3.2 |
| AR-18 | `attempted = try_number > 0`, `retried = try_number > 1`; gold attempt counts use attempted rows only; `upstream_failed` is counted from unattempted rows | FD Q4:A |
| AR-19 | Gold views read only silver, never expose `conf` values, `extra`, `command` or hostnames; `mv_airflow_failed_run` shows argument names only | FR-4.4, SECURITY |
| AR-20 | Gold files follow the platform rules: `CREATE MATERIALIZED VIEW ${mv_database}.<name>`, a `COMMENT` without `;`, `PARTITION BY event_date`, `REFRESH ASYNC START('2026-12-01 00:45:00') EVERY (INTERVAL 1 HOUR)`, only `${mv_database}`, `${catalog}`, `${namespace}` | Platform MV rules |
| AR-21 | Enrichment never raises on content: unknown values give null derived fields | NFR (as Polaris) |
