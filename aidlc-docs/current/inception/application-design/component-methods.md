# Component Methods — Spark Lineage Audit

Detailed rules follow in Functional Design.

## L1 `lineage_audit`
- `parse_object_key(key) -> dict | None`: product, environment, day, root run ID from `<product>/<env>/<yyyy-mm-dd>/<uuid>/<epoch-ms>.json`.
- `parse_event(text) -> dict`: the event as a dict, or a parse error.
- `run_row(event, bronze_row) -> dict`: one `lineage_run` row (level, parent, root DAG and task, application, times, state rank).
- `dataset_rows(event, bronze_row) -> list[dict]`: inputs and outputs, resolved names, snapshot, statistics, `self_reference`.
- `column_rows(event, bronze_row) -> list[dict]`: one row per output field and input field with transformations.
- `resolve_dataset(dataset) -> (catalog, namespace, table)`: from the `catalog` and `symlinks` facets, else the storage path.
- `root_task(name) -> (dag_id, task_id)`: from `<dag_id>.<task_id>`.
- `merge_runs(rows) -> list[dict]`: field-wise reduction per run ID within a chunk (same rules as the MERGE).

## L3 bronze
- `bronze_frame(spark, source_path)`: the stream with key and event fields as columns.
- `process(spark, config)`.

## L4 silver
- `merge_sql(target, view, table)`: per-table MERGE (field-wise upsert for runs, coalescing upsert for datasets, insert-only for columns).
- `process(spark, config)`: three streams; one failing doesn't stop the others; the run fails at the end.
