# Component Methods — Airflow Job Audit

## C1 `airflow_audit.py`
| Signature | Purpose |
|---|---|
| `SOURCES` (`dag_run`, `task_instance`, `task_history`, `audit_log`), `bronze_columns(source)`, `SILVER_COLUMNS`, `SILVER_KEY_COLUMNS` | Contracts |
| `source_view(config, source)` | `<airflow_audit_source>.<view>`, validated |
| `source_to_bronze(row, source, copied_at, loader) -> tuple | None` | View row → bronze (id, event time, canonical JSON, copy metadata) |
| `parse_dag_id(dag_id) -> DagScope` | `<product>-main|uat-<workflow>` → product, environment (`prod`/`uat`), workflow; platform DAGs → none |
| `run_actor(run_type, triggered_by, user) -> str` | Actor type of a run's trigger (scheduler, person, product writer, platform service) |
| `conf_argument_names(conf) -> list[str]` | Names of the trigger-time arguments |
| `enrich_dag_run`, `enrich_task_attempt`, `enrich_audit_log` | Bronze → silver rows (never raise on content) |
| `newer(incoming, existing) -> bool` | Latest-version rule (by `updated_at`) |

## C2–C4
As the `polaris` notebooks (`ensure_bronze_table`, `bronze_watermark`, `pull_query`, `fetch_rows`, `ingest_source`, `process`; `create_table_sql`, `merge_sql`, `merge_chunk`, `run_stream`, `process_source`), with `merge_sql` producing an upsert (`WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET … WHEN NOT MATCHED THEN INSERT`) for runs and attempts.
