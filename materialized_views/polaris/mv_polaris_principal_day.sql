CREATE MATERIALIZED VIEW ${mv_database}.mv_polaris_principal_day
COMMENT 'Polaris catalog activity per day, principal, actor type, data product, environment and operation category: calls (AFTER events), attempts (BEFORE events) and incomplete calls (attempts without a completion: failed or denied).'
PARTITION BY event_date
REFRESH ASYNC START('2026-11-27 11:05:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    principal,
    actor_type,
    data_product,
    environment,
    operation_category,
    SUM(CASE WHEN phase = 'after' THEN 1 ELSE 0 END) AS calls,
    SUM(CASE WHEN phase = 'before' THEN 1 ELSE 0 END) AS attempts,
    GREATEST(SUM(CASE WHEN phase = 'before' THEN 1 ELSE 0 END) - SUM(CASE WHEN phase = 'after' THEN 1 ELSE 0 END), 0) AS incomplete
FROM ${catalog}.${namespace}.polaris_catalog_event
GROUP BY event_date, principal, actor_type, data_product, environment, operation_category
