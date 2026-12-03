# Components — Spark Lineage Audit

| Id | Component | Location | Responsibility |
|---|---|---|---|
| L1 | Shared logic | `notebooks/common/lineage_audit.py` | Source contract (bronze and silver columns, keys), object-key parsing, event parsing into run, dataset and column rows, dataset resolution (catalog, namespace, table), state ranking, `self_reference`, redaction of SQL text through `polaris_audit.redact_secrets`; pure Python |
| L2 | Bronze deploy | `notebooks/workload/lineage/deploy/deploy_bronze_tables.py`, workflow `lineage_deploy` (manual) | Creates or checks `lineage_openlineage_event_s3_brz`; never alters |
| L3 | Bronze ingestion | `notebooks/workload/lineage/bronze/bronze_ingestion.py`, task `lineage_openlineage_event_s3_brz_load` | File stream on `<lineage_source>*/*/*/*/*.json` (`wholetext`, `availableNow`, `maxFileAge` 31 days), key fields by Spark SQL, append to bronze; checkpoint `<checkpoint_path>/lineage/lineage_openlineage_event_s3_brz` |
| L4 | Silver | `notebooks/workload/lineage/silver/silver_processing.py`, task `lineage_load` | Three `availableNow` streams on bronze (`lineage_run`, `lineage_dataset`, `lineage_column`), driver-side parsing in chunks with L1, MERGE per table; checkpoints `<checkpoint_path>/lineage/<silver table>` |
| L5 | Gold | `materialized_views/lineage/*.sql` | `mv_lineage_table_edge_day`, `mv_lineage_column_edge`, `mv_lineage_run_day`, reading silver only, names only |
| L6 | Workflows | `workflows/lineage/lineage_audit.json`, `lineage_deploy.json` | Hourly load at minute 5 (bronze, then silver); manual deploy |
| L7 | Config | `configs/{dev,uat,prod}.yml` | `lineage_source: "s3a://lakehouse-lineage/"` |
| L8 | Tests | `tests/lineage/` | Unit, Hypothesis, notebook tests with fakes, workflow and view contracts |
