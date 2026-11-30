# Functional Design Plan — `airflow`

Input:
- requirements FR-1 to FR-5;
- Application Design AD-1 to AD-7;
- the live views from the paired platform intent: `airflow_audit.audit_export.*`, verified 2026-11-30.

Live values (read-only, 2026-11-30):
- **Runs:** `scheduled`/`TIMETABLE`/no user (217), `manual`/`CLI`/`default` (42), `manual`/`UI`/person (15).
- **DAG ids:** `<product>-main|uat-<workflow>` only.
- **`conf`:** `{"task_args": {<task>: {<argument>: value}}}`.
- **Audit log owners:** `airflow` (task-state events, 3767), `default` (CLI, 1135), none (237), persons (29).
- **Audit log events:** task states (`running`, `success`, `failed`, `up_for_retry`, `state mismatch`, `heartbeat timeout`), `cli_*`, and UI/API actions (`trigger_dag_run`, `patch_dag`, `delete_dag`, `post_clear_task_instances`, `bulk_dag_runs`).
- **Tasks:** 586 `upstream_failed` with `try_number` 0, and 172 tries above 1.
- **CLI masking:** `log.extra.full_command` has passwords masked by Airflow (`'********'`).

Answered with the recommended options under the user's standing instruction ("consider recommended actions approved and proceed"):

## Q1 Actor of a run or log row
A) `scheduler` for scheduled runs. `platform_service` for the users `airflow` and `default` (Airflow's own and CLI automation: Jenkins, the start scripts) or no user. Otherwise `audit_sql.actor_type(user)`: `person` / `product_writer` / `platform_service`.
B) `audit_sql.actor_type` only (`default` would count as a person)

[Answer]: A

## Q2 Secrets in `conf` and `extra`
A) Silver keeps `conf` and `extra` in full, except values of secret-named keys (`redact_secrets`, as Polaris PR-14) and the value after a secret-named CLI flag in `full_command` (`--password`, `--token`, …), which become `***`. Gold never shows `conf` values or `extra`.
B) Keep them verbatim
X) Other

[Answer]: A

## Q3 Partition of the upserted tables
A) `event_date` set from the first version seen: runs `date(run_after)`, attempts `date(coalesce(scheduled_dttm, queued_dttm, start_date, updated_at))`. The merge never updates `event_date`, so a row never moves between partitions. Merge key: the natural key only.
B) Unpartitioned
X) Other

[Answer]: A

## Q4 Tasks that never ran (`try_number` 0)
A) Kept in silver (`attempted = false`; for example `upstream_failed`). Gold counts attempts only when `attempted` is true and counts `upstream_failed` separately. A try-0 row that Airflow later schedules as try 1 stays as it last was (a stale `none` or `scheduled` row); documented.
B) Dropped
X) Other

[Answer]: A

## Steps
- [x] Business logic model
- [x] Business rules
- [x] Domain entities (with PBT properties)
