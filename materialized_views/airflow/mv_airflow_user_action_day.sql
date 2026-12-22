CREATE MATERIALIZED VIEW ${mv_database}.mv_airflow_user_action_day
COMMENT 'Airflow audit log actions other than task state changes, per day, actor, actor type, category (cli or user_action), event, data product and environment: actions and the first and last action time.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-01 09:45:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    actor,
    actor_type,
    event_category,
    event,
    data_product,
    environment,
    COUNT(*) AS actions,
    MIN(event_time) AS first_action_time,
    MAX(event_time) AS last_action_time
FROM ${catalog}.${namespace}.airflow_audit_log
WHERE event_category IN ('cli', 'user_action')
GROUP BY event_date, actor, actor_type, event_category, event, data_product, environment
