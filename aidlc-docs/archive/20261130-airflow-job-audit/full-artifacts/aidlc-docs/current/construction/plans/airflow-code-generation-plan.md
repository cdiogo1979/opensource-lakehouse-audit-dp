# Code Generation Plan — `airflow`

- [x] 1. C1 `notebooks/common/airflow_audit.py`: contracts, bronze mapping, DAG scope, actors, redaction, categories, enrichers, latest version
- [x] 2. C2 `notebooks/workload/airflow/deploy/deploy_bronze_tables.py`
- [x] 3. C3 `notebooks/workload/airflow/bronze/bronze_ingestion.py` (per-source change column)
- [x] 4. C4 `notebooks/workload/airflow/silver/silver_processing.py` (upsert for runs and tries, insert-only log, checkpoint per source)
- [x] 5. C6 `workflows/airflow/airflow_audit.json` (:35), `airflow_deploy.json`
- [x] 6. C5 `materialized_views/airflow/mv_airflow_{run_day,task_failure_day,user_action_day,failed_run}.sql` (:45)
- [x] 7. `configs/{dev,uat,prod}.yml`: `airflow_audit_source`
- [x] 8. Tests `tests/airflow/` (`airflow_testing.py` loader, examples, Hypothesis properties, notebooks with fakes, workflows and views)
- [x] 9. `README.md` (layout, `airflow` subproject), `AGENTS.md` (subproject list, test loader)
- [x] 10. Code summary
