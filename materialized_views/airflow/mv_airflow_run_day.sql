CREATE MATERIALIZED VIEW ${mv_database}.mv_airflow_run_day
COMMENT 'Airflow DAG runs per day (the day each run was due), data product, environment, workflow, DAG, run type, actor type and state: runs, failed runs, and average and longest run duration and delay after the run was due, in seconds.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-01 09:45:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    data_product,
    environment,
    workflow,
    dag_id,
    run_type,
    actor_type,
    state,
    COUNT(*) AS runs,
    SUM(CASE WHEN failed THEN 1 ELSE 0 END) AS failed_runs,
    AVG(duration_seconds) AS avg_duration_seconds,
    MAX(duration_seconds) AS max_duration_seconds,
    AVG(delay_seconds) AS avg_delay_seconds,
    MAX(delay_seconds) AS max_delay_seconds
FROM ${catalog}.${namespace}.airflow_dag_run
GROUP BY event_date, data_product, environment, workflow, dag_id, run_type, actor_type, state
