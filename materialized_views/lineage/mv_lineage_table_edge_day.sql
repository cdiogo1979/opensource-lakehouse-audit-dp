CREATE MATERIALIZED VIEW ${mv_database}.mv_lineage_table_edge_day
COMMENT 'Table lineage per day (the day of the Spark session or Airflow task), data product and environment of the writing session: each input table to output table edge written by Spark actions, with runs, jobs and the last time seen. An input that is also its action output (a foreachBatch MERGE target) and tables that could not be resolved are left out.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-02 07:15:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    o.event_date,
    o.product,
    o.environment,
    i.catalog AS input_catalog,
    i.namespace AS input_namespace,
    i.table_name AS input_table,
    o.catalog AS output_catalog,
    o.namespace AS output_namespace,
    o.table_name AS output_table,
    COUNT(DISTINCT o.run_id) AS runs,
    COUNT(DISTINCT o.job_name) AS jobs,
    MAX(o.event_time) AS last_seen
FROM ${catalog}.${namespace}.lineage_dataset o
JOIN ${catalog}.${namespace}.lineage_dataset i
    ON i.run_id = o.run_id AND i.direction = 'input' AND NOT i.self_reference
WHERE o.direction = 'output'
    AND o.table_name IS NOT NULL AND i.table_name IS NOT NULL
GROUP BY o.event_date, o.product, o.environment, i.catalog, i.namespace, i.table_name, o.catalog, o.namespace, o.table_name
