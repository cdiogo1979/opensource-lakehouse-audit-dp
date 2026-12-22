CREATE MATERIALIZED VIEW ${mv_database}.mv_lineage_run_day
COMMENT 'Spark application runs per day, data product, environment, Airflow DAG (null for Jupyter) and Spark app name: runs, completed, failed and unfinished runs, and average and longest duration in seconds.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-02 07:15:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    product,
    environment,
    root_dag_id,
    app_name,
    COUNT(*) AS runs,
    SUM(CASE WHEN state = 'COMPLETE' THEN 1 ELSE 0 END) AS completed_runs,
    SUM(CASE WHEN state IN ('FAIL', 'ABORT') THEN 1 ELSE 0 END) AS failed_runs,
    SUM(CASE WHEN state_rank < 3 THEN 1 ELSE 0 END) AS unfinished_runs,
    AVG(duration_seconds) AS avg_duration_seconds,
    MAX(duration_seconds) AS max_duration_seconds
FROM ${catalog}.${namespace}.lineage_run
WHERE run_level = 'application'
GROUP BY event_date, product, environment, root_dag_id, app_name
