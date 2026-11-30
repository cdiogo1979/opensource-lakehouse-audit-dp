# Components — Airflow Job Audit

Decisions: [application-design-plan.md](../plans/application-design-plan.md) Q1–Q4 (all A).

| Id | Component | Location | Responsibility |
|---|---|---|---|
| C1 | Airflow audit logic | `notebooks/common/airflow_audit.py` | Sources and contracts; view row → bronze; bronze → silver per source; DAG-id parsing (product, bundle environment, workflow); actors; durations and delays; `conf` argument names; reuses `audit_sql` (`actor_type`, `canonical_json`, `to_int`, `utc_naive`, `deduplicate`, `chunked`, `ddl_columns`) and `polaris_audit` (`redact_secrets`) unchanged |
| C2 | Bronze deploy | `notebooks/workload/airflow/deploy/deploy_bronze_tables.py`; workflow `airflow_deploy` (manual) | Creates or checks the four bronze tables |
| C3 | Bronze ingestion | `notebooks/workload/airflow/bronze/bronze_ingestion.py`; task `airflow_audit_brz_load` | Per source: watermark minus lookback on `updated_at` (runs, task instances, history) or `dttm` (log); pull through `lakehouse_starrocks.connect()`; append |
| C4 | Silver processing | `notebooks/workload/airflow/silver/silver_processing.py`; task `airflow_audit_load` | Streams bronze; runs and attempts **upserted** (latest `updated_at` wins); log insert-only |
| C5 | Gold views | `materialized_views/airflow/mv_airflow_*.sql` (4) | Runs per DAG and day, task failures and retries, manual actions per user, failed runs detail |
| C6 | Tests | `tests/airflow/` | Examples, Hypothesis properties (PBT Partial), notebooks with fakes, workflows and views |

## Platform (paired intent)
| Id | Component | Responsibility |
|---|---|---|
| P1 | Export views | Schema `audit_export` in Airflow's database: four views (AD-1) |
| P2 | Read-only login | `airflow_audit_reader`: `SELECT` on the four views only; TLS only |
| P3 | TLS on `airflow-postgres` | Own CA; `hostssl` for the new login; other logins unchanged |
| P4 | Network path | StarRocks FE and BE reach `airflow-postgres` (a core-or-Airflow-defined internal network, as `polaris-audit`) |
| P5 | Catalog | StarRocks JDBC catalog `airflow_audit` (vendored PostgreSQL driver) |
| P6 | Grants | `platform_sources.airflow_audit` (`USAGE` + `SELECT` on `audit_export`); `audit.yaml` owner, developer, writer `read` |
| P7 | Upgrades | Drop `audit_export` before an Airflow DB migration; re-created at start |
