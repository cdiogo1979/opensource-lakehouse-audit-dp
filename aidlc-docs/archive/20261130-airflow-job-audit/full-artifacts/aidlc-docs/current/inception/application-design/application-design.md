# Application Design — Airflow Job Audit

Consolidates [components.md](components.md), [component-methods.md](component-methods.md), [services.md](services.md), [component-dependency.md](component-dependency.md). Decisions Q1–Q4 (all A).

## Decisions
| Id | Decision |
|---|---|
| AD-1 | Platform-owned views `audit_export.airflow_dag_runs`, `airflow_task_instances`, `airflow_task_instance_history`, `airflow_log` through the StarRocks JDBC catalog `airflow_audit` (Polaris pattern) |
| AD-2 | Four bronze tables (`*_db_brz`), JSON payloads; watermarks `updated_at` (runs, task instances, history) and `dttm` (log) minus a lookback |
| AD-3 | Silver: runs and attempts upserted (latest `updated_at` wins), attempts from current and history in one table; log insert-only |
| AD-4 | `airflow_audit` at :35, views at :45; manual `airflow_deploy` |
| AD-5 | `notebooks/common/airflow_audit.py`, reusing `audit_sql` and `polaris_audit` helpers unchanged |
| AD-6 | Config key `airflow_audit_source: "airflow_audit.audit_export"` |
| AD-7 | Upserted silver tables partitioned by a write-once column |

## Security compliance (this stage)
SECURITY-06: read-only login on four views, catalog grants to writer, owners, developers only; SECURITY-01: TLS `verify-full` on the new path (platform); SECURITY-05: only the watermark is a query parameter, names validated; SECURITY-03: logs carry counts only, never `conf` or `extra`; SECURITY-11: misuse cases — `conf` values or audit-log `extra` reaching analysts (excluded from gold), a crafted DAG id or argument name (treated as data); SECURITY-12: no credentials here. N/A: -02, -04, -08. No blocking finding.

## Open points for the paired intent
Network path for StarRocks to `airflow-postgres` (Airflow's network is defined in `compose.airflow.yml`, which isn't always loaded); StarRocks' mapping of `timestamp` columns over JDBC; the Airflow upgrade procedure.
