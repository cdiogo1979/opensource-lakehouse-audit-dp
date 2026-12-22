# Functional Design — `job-audit` (Airflow job audit)

Consolidated current design of the `airflow` subproject: sources, bronze pull, silver enrichment and merge, gold views. Architecture: [`../application-design.md`](../application-design.md). History: the [Airflow Job Audit intent archive](../../../archive/20261130-airflow-job-audit/intent-summary.md). Platform contract: `opensource-lakehouse-infra` `aidlc-docs/knowledge/opensource-lakehouse-infra/functional-design/airflow-audit-export.md`.

Verified 2026-11-30 in uat and production (see the application design). Decisions from the functional design plan: Q1:A actors (`airflow`/`default` as platform services), Q2:A redaction, Q3:A write-once `event_date`, Q4:A try-0 rows kept.

# Business logic

Rules are `AR-n` (below). Pattern: `aidlc-docs/knowledge/polaris/functional-design/catalog-audit.md`. Platform contract: AD-1 (live as `airflow_audit.audit_export.*` since 2026-11-30).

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
One `availableNow` stream per **source**, with checkpoint `<checkpoint_path>/airflow/<source>`. Both task sources feed `airflow_task_attempt`. Each micro-batch stays a DataFrame (since 2026-12-02; formerly read on the driver in chunks of 20000 and goes through three steps.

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

The first run creates the silver tables, partitioned by `event_date`, format v2. Before merging, each run drops any retired column (`RETIRED_SILVER_COLUMNS`) that an existing table still has (AR-22). One source's failure doesn't stop the others, and the run fails at the end.

## F5 Gold (C5 `materialized_views/airflow/`, refreshed every 12 hours from 09:45)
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

# Rules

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
| AR-15 | Within a micro-batch, one row per silver key (window): the greatest `updated_at` (ties: the later copy); the log keeps the earliest copy per `log_id` | AD Q1:A; DataFrame-only 2026-12-02 |
| AR-16 | Runs and attempts merge on the natural key only (`dag_run_id`; `dag_id, run_id, task_id, map_index, try_number`); a matched row is updated only when the incoming `updated_at` is greater (or the stored one is null); `event_date` and `first_copied_at` are never updated | AD Q1:A, FD Q3:A |
| AR-17 | The audit log is insert-only on `log_id`: retries, replays and lost checkpoints never duplicate or change rows | FR-3.2 |
| AR-18 | `attempted = try_number > 0`, `retried = try_number > 1`; gold attempt counts use attempted rows only; `upstream_failed` is counted from unattempted rows | FD Q4:A |
| AR-19 | Gold views read only silver, never expose `conf` values, `extra`, `command` or hostnames; `mv_airflow_failed_run` shows argument names only | FR-4.4, SECURITY |
| AR-20 | Gold files follow the platform rules: `CREATE MATERIALIZED VIEW ${mv_database}.<name>`, a `COMMENT` without `;`, `PARTITION BY event_date`, `REFRESH ASYNC START('2026-12-01 00:45:00') EVERY (INTERVAL 1 HOUR)`, only `${mv_database}`, `${catalog}`, `${namespace}` | Platform MV rules |
| AR-21 | Enrichment never raises on content: unknown values give null derived fields | NFR (as Polaris) |
| AR-22 | Silver has no `copy_task`: in this source it would only name the `airflow_audit` loader, whose runs are already rows of the source. Bronze keeps it. Each silver run drops a retired silver column (`RETIRED_SILVER_COLUMNS`) from an existing table with `ALTER TABLE ... DROP COLUMN` before merging, so code and table change in the same run. This reads only the schema and changes only metadata | Intent `20261204-airflow-silver-drop-copy-task` |

# Entities

## Bronze (each)
`<id> STRING, event_time TIMESTAMP, payload STRING, copied_at TIMESTAMP, copy_task STRING`; ids `id` (runs, task instances, log), `task_instance_id` (history).

## Silver `airflow_dag_run` (key `dag_run_id`; upsert)
| Column | Type | From |
|---|---|---|
| dag_run_id | BIGINT | `id` |
| dag_id, run_id | STRING | view |
| data_product, environment, workflow | STRING | AR-6 |
| run_type, triggered_by | STRING | view |
| triggering_user | STRING | `triggering_user_name` |
| actor_type | STRING | AR-7 |
| state | STRING | view |
| failed | BOOLEAN | `state = 'failed'` |
| queued_at, start_date, end_date, logical_date, run_after, data_interval_start, data_interval_end, created_at, updated_at | TIMESTAMP | view (UTC) |
| duration_seconds, queue_seconds, delay_seconds | DOUBLE | AR-9 |
| conf | STRING | AR-10 |
| conf_argument_names | ARRAY<STRING> | AR-11 |
| bundle_version | STRING | view |
| clear_number | INT | view |
| backfill_id | BIGINT | view |
| event_date | DATE | AR-14 (write-once) |
| payload, first_copied_at, loaded_at | STRING, TIMESTAMP, TIMESTAMP | copy metadata (`first_copied_at` write-once; no `copy_task`, AR-22) |

## Silver `airflow_task_attempt` (key `dag_id, run_id, task_id, map_index, try_number`; upsert)
| Column | Type | From |
|---|---|---|
| dag_id, run_id, task_id | STRING | view |
| map_index, try_number, max_tries | INT | view |
| task_instance_id | STRING | `id` / `task_instance_id` |
| source | STRING | `current` / `history` |
| data_product, environment, workflow | STRING | AR-6 |
| state | STRING | view |
| attempted, failed, retried | BOOLEAN | AR-18 |
| start_date, end_date, queued_dttm, scheduled_dttm, updated_at | TIMESTAMP | view |
| duration_seconds | DOUBLE | `duration` or AR-9 |
| operator, custom_operator_name, task_display_name, pool, queue, hostname, executor, retry_reason | STRING | view |
| priority_weight | INT | view |
| event_date | DATE | AR-14 (write-once) |
| payload, first_copied_at, loaded_at | | copy metadata |

## Silver `airflow_audit_log` (key `log_id`; insert-only)
| Column | Type | From |
|---|---|---|
| log_id | BIGINT | `id` |
| event_time | TIMESTAMP | `dttm` |
| event_date | DATE | AR-14 |
| event | STRING | view |
| event_category | STRING | AR-12 |
| dag_id, run_id, task_id | STRING | view |
| map_index, try_number | INT | view |
| logical_date | TIMESTAMP | view |
| data_product, environment, workflow | STRING | AR-6 (null without `dag_id`) |
| actor, actor_display_name | STRING | `owner`, `owner_display_name` |
| actor_type | STRING | AR-8 |
| command | STRING | AR-13 |
| extra | STRING | AR-13 (redacted) |
| payload, first_copied_at, loaded_at | | copy metadata |

## Gold
`mv_airflow_run_day`, `mv_airflow_task_failure_day`, `mv_airflow_user_action_day`, `mv_airflow_failed_run` (F5).

## Relationships
- Run 1–n attempts (`dag_id, run_id`); attempt current ↔ history by natural key (one row per try).
- Log rows refer to a run/task when `dag_id`/`run_id`/`task_id` are set (no enforced link).

## PBT properties (Partial: pure functions)
| Function | Property |
|---|---|
| `parse_dag_id` | for generated product (no `-main-`/`-uat-` inside), env, workflow: round trip `f"{p}-{e}-{w}"` → (p, prod/uat, w); strings without the markers → (null, null, input) |
| `redact_conf` | idempotent; keeps every non-secret key and value; no secret-named key keeps a value other than `***`; never raises on any text |
| `conf_argument_names` | sorted, distinct; each name is a key path present in the input; no value of the input appears unless it is also a key |
| `redact_command` | idempotent; the token after a secret flag is `***`; other tokens unchanged |
| `latest_per_key` | one row per key; each kept row has the maximum `updated_at` of its key; order-independent up to ties |
| `newer` | antisymmetric for distinct times; null stored → incoming wins |
| durations | never negative; null when either end is null |
| enrichers | never raise on generated rows (random JSON, nulls, odd types) |
