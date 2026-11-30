# Domain Entities — `airflow`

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
| payload, first_copied_at, loaded_at, copy_task | STRING, TIMESTAMP, TIMESTAMP, STRING | copy metadata (`first_copied_at` write-once) |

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
| payload, first_copied_at, loaded_at, copy_task | | copy metadata |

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
| payload, first_copied_at, loaded_at, copy_task | | copy metadata |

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
