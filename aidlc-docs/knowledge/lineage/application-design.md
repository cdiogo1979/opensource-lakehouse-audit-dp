# Application Design — `lineage` subproject (Spark lineage)

The tables and columns every Spark session reads and writes (Airflow runs and Jupyter, every product), landed twice a day in the `audit` product from the platform's OpenLineage events, with the latest lineage per table and per column as gold tables. Current since 2026-12-02; history: the [Spark Lineage Audit intent archive](../../archive/20261202-spark-lineage-audit/intent-summary.md). Functional design: [`functional-design/spark-lineage.md`](functional-design/spark-lineage.md). Platform side: `opensource-lakehouse-infra` intent `20261202-spark-openlineage-capture` (`docs/reference/spark-lineage.md`).

## Flow
```text
Spark sessions (every product) --OpenLineage listener + platform extension (column lineage for stream micro-batches
  and Python UDFs; lineage-bucket reads merged)--> RustFS bucket lakehouse-lineage (one JSON event per object, 30 days)
  --lineage_audit at 07:05 and 19:05, task 1 bronze/bronze_ingestion.py (file stream, new files only)--> lineage_openlineage_event_s3_brz
  --task 2 silver/silver_processing.py (three availableNow streams, Spark SQL)--> lineage_run, lineage_dataset (merged), lineage_column (insert-only)
  --task 3 gold/gold_processing.py (changed tables only)--> lineage_table_latest, lineage_column_latest (Iceberg)
  --views refresh at 07:15 and 19:15--> mv_lineage_table_edge_day, mv_lineage_column_edge_day, mv_lineage_run_day
```

## Source contract (AD-1, owned by the platform)
Bucket `lakehouse-lineage`, objects `<product>/<environment>/<yyyy-mm-dd UTC>/<root-run-id>/<epoch-ms>.json` (the root run is the Airflow task attempt or the Jupyter session), versioned, 30 days. Read with the S3A reader key the platform mounts for products whose file reads `platform_sources.spark_lineage` (`create_spark_session` sets it for that bucket only); config `lineage_source: "s3a://lakehouse-lineage/"`. Events: job namespace `lakehouse.<product>.<env>`; application job `<app name>` (parent: the Airflow task `<dag_id>.<task_id>`), action jobs `<app name>.<action>.<table>`; `parent.root` names the Airflow task; datasets `s3://<bucket>` + storage path, with `catalog`, `symlinks`, `version` (snapshot), `schema`, `columnLineage`, statistics facets.

## Components
| Component | Location | Responsibility |
|---|---|---|
| Shared logic | `notebooks/common/lineage_audit.py` | Contracts, object-key pattern, per-table event schemas (`SILVER_SCHEMA`), the silver Spark SQL (`events_sql`, `SILVER_SQL`), SQL credential redaction (UDF body), gold contracts |
| DataFrame helpers | `notebooks/common/spark_frames.py` | Python UDFs from `notebooks.common`, window dedup, MERGE from a temp view, stream progress metrics (shared by every subproject) |
| Bronze deploy | `deploy/deploy_bronze_tables.py`, workflow `lineage_deploy` (manual) | Creates or checks `lineage_openlineage_event_s3_brz`; never alters |
| Bronze ingestion | `bronze/bronze_ingestion.py`, task `lineage_audit_brz_load` | File stream (`wholetext`, `availableNow`, `maxFileAge` 31 days), fields by Spark SQL, `parse_error` for invalid files, append |
| Silver | `silver/silver_processing.py`, task `lineage_load` | Three streams on bronze, one checkpoint per silver table; each micro-batch parsed with its table's schema, reduced per key and merged, nothing collected or counted |
| Gold | `gold/gold_processing.py`, task `lineage_latest_load` | `lineage_table_latest`, `lineage_column_latest`: recompute only tables changed since the watermark, MERGE with delete markers |
| Views | `materialized_views/lineage/*.sql` | Three twice-a-day views partitioned by `event_date`, names and counts only |
| Reset | `ops/ops_reset_tables.py`, workflow `lineage_reset` | Manual fresh load (`notebooks/common/reset_tables.py`, as every subproject) |

## Decisions
- **Bronze as a file stream** parsed by Spark SQL (AD-2); invalid files kept with `parse_error`.
- **Silver in Spark SQL** (no driver collection, no counts, no cache): runs merged field by field, datasets with the newest known value per field, columns insert-only; `event_date` (object-key day) and `first_copied_at` write-once.
- **`self_reference`**: an input that is also its write's target (a `foreachBatch` MERGE target) is kept in silver and left out of gold edges.
- **Per-table schemas and a join for column inputs**: column lineage is parsed only for `lineage_column`, and inputs are resolved once per run and dataset (production ran out of memory otherwise).
- **Gold tables, not views, for the latest lineage**, updated incrementally (user decision); the views stay for daily edges and runs.
- **A write** is an output with Spark's row count (`append_data`, `replace_data`); stream reads and `create_table` aren't writes.
- **One stream for every environment**: each audit environment reads all products' events, so `catalog` tells production (`lakehouse`) from uat (`lakehouse_uat`).
- **Semantic model:** `semantic_models/lineage/lineage.yml` (`audit_lineage`): the three silver tables and both gold tables; datasets and column edges joined to runs, the latest table to its last run, latest columns to their table; Spark sessions are `run_level = 'application'`; 18 metrics; `sql` left out.

## Verified
2026-12-02: uat and production; TPC-H silver tables show their bronze table and every column from bronze (`DIRECT IDENTITY`) in both environments' gold tables. Bronze jobs built from fetched or generated rows have no upstream (follow-up).
