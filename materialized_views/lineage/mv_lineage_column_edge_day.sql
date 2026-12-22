CREATE MATERIALIZED VIEW ${mv_database}.mv_lineage_column_edge_day
COMMENT 'Column lineage per day, data product and environment of the writing session: each input column to output column edge with its transformation type and subtype (for example DIRECT IDENTITY, DIRECT AGGREGATION, INDIRECT FILTER), runs and the last day seen. Edges from a table to itself (a foreachBatch MERGE target) and unresolved tables are left out.'
PARTITION BY event_date
REFRESH ASYNC START('2026-12-02 07:15:00') EVERY (INTERVAL 12 HOUR)
AS
SELECT
    event_date,
    product,
    environment,
    input_catalog,
    input_table_namespace AS input_namespace,
    input_table,
    input_field,
    output_catalog,
    output_table_namespace AS output_namespace,
    output_table,
    output_field,
    transformation_type,
    transformation_subtype,
    COUNT(DISTINCT run_id) AS runs,
    MAX(first_copied_at) AS last_seen
FROM ${catalog}.${namespace}.lineage_column
WHERE NOT self_reference AND input_table IS NOT NULL AND output_table IS NOT NULL
GROUP BY event_date, product, environment, input_catalog, input_table_namespace, input_table, input_field,
    output_catalog, output_table_namespace, output_table, output_field, transformation_type, transformation_subtype
