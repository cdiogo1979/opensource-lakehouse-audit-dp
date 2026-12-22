CREATE MATERIALIZED VIEW ${mv_database}.mv_airflow_task_failure_day
COMMENT 'Airflow task tries per day, data product, environment, workflow, DAG and task: attempts (tries that ran), failed and retried attempts, tasks skipped because an upstream task failed, the highest try number and the average try duration in seconds.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-01 09:45:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    data_product,
    environment,
    workflow,
    dag_id,
    task_id,
    SUM(CASE WHEN attempted THEN 1 ELSE 0 END) AS attempts,
    SUM(CASE WHEN attempted AND failed THEN 1 ELSE 0 END) AS failed_attempts,
    SUM(CASE WHEN attempted AND retried THEN 1 ELSE 0 END) AS retried_attempts,
    SUM(CASE WHEN NOT attempted AND state = 'upstream_failed' THEN 1 ELSE 0 END) AS upstream_failed,
    MAX(try_number) AS max_try_number,
    AVG(CASE WHEN attempted THEN duration_seconds END) AS avg_duration_seconds
FROM ${catalog}.${namespace}.airflow_task_attempt
GROUP BY event_date, data_product, environment, workflow, dag_id, task_id
