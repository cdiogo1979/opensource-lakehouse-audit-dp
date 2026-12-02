# Business Rules — `lineage`

| Id | Rule | Source |
|---|---|---|
| LR-1 | The source is config `lineage_source` (default `s3a://lakehouse-lineage/`): an `s3a://` URI of a bucket name ending in `/`; the stream path is `<lineage_source>*/*/*/*/*.json` | AD-1, SECURITY-05 |
| LR-2 | Bronze `lineage_openlineage_event_s3_brz` is append-only, created by `lineage_deploy` and never altered; an existing table with other columns stops the deploy | FR-1.1 |
| LR-3 | Bronze is a file stream (`text`, `wholetext`, `availableNow`, `maxFileAge` 31 days, checkpoint `<checkpoint_path>/lineage/lineage_openlineage_event_s3_brz`); every new file becomes one row; fields are computed by Spark SQL, not on the driver | AD-2 |
| LR-4 | `object_key` = the file path after the bucket; it matches `<product>/<environment>/<yyyy-mm-dd>/<uuid>/<digits>.json` (product and environment: lowercase letters, digits, `-`), else `parse_error = invalid_key` and the key fields are null | AD-1 |
| LR-5 | `event_time`, `event_type`, `run_id`, `job_namespace`, `job_name` are read from the JSON; a file whose `eventType` or `run.runId` can't be read gets `parse_error = invalid_event` (kept, never dropped) | FR-1.1 |
| LR-6 | Silver reads bronze rows without `parse_error` only; skipped rows are counted | FR-2.4 |
| LR-7 | `run_level`: `application` when `jobType.jobType` = `APPLICATION`, else `action` | FD Q1:A |
| LR-8 | Parent: `parent.run.runId` and `parent.job.name`; root: `parent.root.job.name` (else the parent's); `root_dag_id`, `root_task_id` = the root job name split at its first `.` when the root namespace is the run's own `lakehouse.<product>.<env>` and both parts are non-empty, else null (Jupyter) | FR-2.1 |
| LR-9 | `state_rank`: START 1, RUNNING 2, COMPLETE, FAIL and ABORT 3, other 0; `state` and `state_time` come from the event with the highest (rank, event time) | AD Q2:A |
| LR-10 | `started_at` = the earliest START time; `ended_at` = the latest time of a rank-3 event; `duration_seconds` only when both are known and not negative | AD Q2:A |
| LR-11 | Run attributes (job, parent, root, application, versions, `sql`) keep the first non-null value seen; a later event never blanks a known value | AD Q2:A |
| LR-12 | `sql`: the `sql.query` text with credentials redacted by `audit_sql.redact_credentials` and truncated to 20000 characters | SECURITY-03 |
| LR-13 | Dataset resolution: `catalog` = `facets.catalog.name`; `namespace`, `table_name` from the first `symlinks` identifier of type `TABLE`, split at its last `.`; when either is missing, from the storage name `<warehouse>/<namespace>/<table>` (exactly three non-empty segments; the warehouse is the catalog); otherwise null | AD-5 |
| LR-14 | `self_reference`: an input whose (namespace, name) is also an output of the same event; once true for a run's dataset, it stays true | AD-5 |
| LR-15 | Dataset rows: `snapshot_id` from `version.datasetVersion`; `row_count`, `file_count`, `size_bytes` from `outputStatistics` (outputs) or `inputStatistics` (inputs); `field_names` = the schema's field names joined by `,`; values from a newer event replace older ones, nulls never replace known values (the final event carries the statistics and snapshot; when an older event fills a field that the newest one lacks, the value kept can depend on arrival order) | FR-2.2 |
| LR-16 | Column rows: one per output field and input field of `columnLineage`, with each transformation (type, subtype, description, masking); no transformation → one row with empty type and subtype; input datasets resolved by the event's own datasets first, else by LR-13's storage rule; `self_reference` when the input dataset is the output dataset | FR-2.3, FD Q2:A |
| LR-17 | Keys: runs `run_id`; datasets `run_id, direction, dataset_namespace, dataset_name`; columns `run_id, output_namespace, output_name, output_field, input_namespace, input_name, input_field, transformation_type, transformation_subtype` | AD-3 |
| LR-18 | Merges: runs field-wise (LR-9 to LR-11); datasets coalescing (LR-15, LR-14); columns insert-only; `event_date` and `first_copied_at` never updated; a replay, a reordered or a repeated event gives the same rows | FR-2.4 |
| LR-19 | `event_date` = the object key's day | FD Q4:A |
| LR-20 | Within a chunk, rows are reduced per key with the same rules as the MERGE before merging | AD-3 |
| LR-21 | Parsing never raises on content: unknown or malformed values give null fields | NFR |
| LR-22 | Gold reads silver only and shows names, counts, states and durations; never `sql` or Spark properties; table edges leave out `self_reference` inputs and unresolved tables | FR-3, SECURITY |
| LR-23 | Gold files follow the platform rules: `CREATE MATERIALIZED VIEW ${mv_database}.<name>`, a `COMMENT` without `;`, `PARTITION BY event_date`, `REFRESH ASYNC START('2026-12-03 00:15:00') EVERY (INTERVAL 1 HOUR)`, only `${mv_database}`, `${catalog}`, `${namespace}` | Platform MV rules, AD-7 |
