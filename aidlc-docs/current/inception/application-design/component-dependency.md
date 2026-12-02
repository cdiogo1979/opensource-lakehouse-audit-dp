# Component Dependencies — Spark Lineage Audit

```text
Spark sessions (every product) --OpenLineage S3 transport--> RustFS lakehouse-lineage (platform, 30 days)
  --L3 file stream (reader key)--> lineage_openlineage_event_s3_brz
  --L4 three streams + L1 parsing--> lineage_run, lineage_dataset, lineage_column
  --L5 StarRocks MVs--> mv_lineage_table_edge_day, mv_lineage_column_edge, mv_lineage_run_day
```

- L1 imports `audit_sql` and `polaris_audit` (never the reverse); L3 and L4 import L1 and `audit_sql`.
- Joins available to consumers: `lineage_run.application_id` = Polaris report `app-id` (polaris subproject); `lineage_run.root_dag_id` / `root_task_id` = Airflow task attempts (airflow subproject); `lineage_dataset.snapshot_id` = Polaris commit report snapshot.
