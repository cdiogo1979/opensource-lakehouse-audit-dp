CREATE MATERIALIZED VIEW ${mv_database}.mv_airflow_failed_run
COMMENT 'Failed Airflow DAG runs, one row each: DAG, data product, environment, workflow, run, how and by whom it was triggered, start, end and duration, the names of its arguments (never their values) and the tasks with a failed try.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-01 09:45:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    r.event_date,
    r.dag_run_id,
    r.dag_id,
    r.data_product,
    r.environment,
    r.workflow,
    r.run_id,
    r.run_type,
    r.triggered_by,
    r.triggering_user,
    r.actor_type,
    r.start_date,
    r.end_date,
    r.duration_seconds,
    array_join(r.conf_argument_names, ', ') AS conf_argument_names,
    f.failed_task_ids
FROM ${catalog}.${namespace}.airflow_dag_run r
LEFT JOIN (
    SELECT dag_id, run_id, group_concat(DISTINCT task_id ORDER BY task_id SEPARATOR ', ') AS failed_task_ids
    FROM ${catalog}.${namespace}.airflow_task_attempt
    WHERE attempted AND failed
    GROUP BY dag_id, run_id
) f ON f.dag_id = r.dag_id AND f.run_id = r.run_id
WHERE r.failed
