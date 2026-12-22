CREATE MATERIALIZED VIEW ${mv_database}.mv_polaris_catalog_change
COMMENT 'Polaris catalog changes (create, drop, rename, register of tables, views and namespaces, and changes to catalogs, principals, roles, grants, policies), one row per call: first time, principal, operation, object, and whether it completed (an AFTER event exists, otherwise the call failed or was denied). No event properties.'
PARTITION BY event_date
REFRESH ASYNC START('2026-11-27 11:05:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    request_id,
    MIN(event_time) AS event_time,
    principal,
    actor_type,
    operation,
    operation_category,
    resource_type,
    catalog_name,
    namespace,
    object_name,
    data_product,
    environment,
    MAX(CASE WHEN phase = 'after' THEN 1 ELSE 0 END) = 1 AS completed
FROM ${catalog}.${namespace}.polaris_catalog_event
WHERE operation_category IN ('ddl', 'admin')
GROUP BY event_date, request_id, principal, actor_type, operation, operation_category, resource_type, catalog_name, namespace, object_name, data_product, environment
