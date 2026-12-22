CREATE MATERIALIZED VIEW ${mv_database}.mv_polaris_table_read_day
COMMENT 'Iceberg table reads reported to Polaris per day, table, principal, actor type and engine (Spark, or StarRocks as its catalog identity): scans, result data files, bytes and planning time. No filters.'
PARTITION BY event_date
REFRESH ASYNC START('2026-11-27 11:05:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    environment,
    data_product,
    catalog_name,
    namespace,
    table_name,
    principal,
    actor_type,
    engine,
    COUNT(*) AS scans,
    SUM(result_data_files) AS result_data_files,
    SUM(total_file_size_bytes) AS scanned_bytes,
    SUM(planning_duration_ms) AS planning_duration_ms
FROM ${catalog}.${namespace}.polaris_scan_report
GROUP BY event_date, environment, data_product, catalog_name, namespace, table_name, principal, actor_type, engine
