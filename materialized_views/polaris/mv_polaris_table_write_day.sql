CREATE MATERIALIZED VIEW ${mv_database}.mv_polaris_table_write_day
COMMENT 'Iceberg commits reported to Polaris per day, table, principal, actor type and operation: commits, records, data files and bytes added and removed.'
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
    operation,
    COUNT(*) AS commits,
    SUM(added_records) AS added_records,
    SUM(removed_records) AS removed_records,
    SUM(added_data_files) AS added_data_files,
    SUM(removed_data_files) AS removed_data_files,
    SUM(added_file_size_bytes) AS added_bytes,
    SUM(removed_file_size_bytes) AS removed_bytes
FROM ${catalog}.${namespace}.polaris_commit_report
GROUP BY event_date, environment, data_product, catalog_name, namespace, table_name, principal, actor_type, operation
