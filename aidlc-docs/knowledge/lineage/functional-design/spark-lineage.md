# Functional Design — `lineage` / spark-lineage

Consolidated from intent `20261202-spark-lineage-audit` (rules LR-1 to LR-28 as last approved and changed during Build and Test).

## Bronze (LR-1 to LR-5)
- Source `<lineage_source>*/*/*/*/*.json`; `lineage_source` must be `s3a://<bucket>/`.
- `lineage_openlineage_event_s3_brz` (append-only, partitioned by `object_date`): `object_key, product, environment, object_date, root_run_id, event_time, event_type, run_id, job_namespace, job_name, payload, parse_error, file_modified_at, copied_at, copy_task`.
- `object_key` = path after the bucket; key fields from `KEY_PATTERN` (`<product>/<env>/<yyyy-mm-dd>/<uuid>/<digits>.json`); `parse_error` = `invalid_key` (key or date) or `invalid_event` (no `eventType` or `run.runId`).
- `copy_task` = the Airflow task `<dag_id>.<task_id>` (platform `LAKEHOUSE_JOB_NAME`), `jupyter.<notebook>`, else the notebook name.

## Silver (LR-6 to LR-21)
- Bronze rows without `parse_error` are parsed with `from_json` and the table's schema (`SILVER_SCHEMA`); rows without a run ID or object date are dropped.
- **lineage_run** (key `run_id`): `run_level` = `application` when `jobType.jobType` is `APPLICATION`, else `action`; parent run and job; root job = `parent.root.job` else `parent.job`; `root_dag_id`, `root_task_id` = the root name split at its first `.` when the root namespace is the run's own; application ID, app name, user, versions; `sql` redacted by the `audit_sql` tokenizer (Python UDF), 20,000 characters at most; `state_rank` START 1, RUNNING 2, COMPLETE/FAIL/ABORT 3, else 0 (or 0 without event time); state and state time of the highest (rank, time, state); `started_at` earliest START, `ended_at` latest rank-3 event, `duration_seconds` from microseconds as DOUBLE. MERGE: state when the incoming (rank, time, state) is higher, least start, greatest end, other attributes kept once known.
- **lineage_dataset** (key `run_id, direction, dataset_namespace, dataset_name`): catalog from the `catalog` facet; namespace and table from the first `TABLE` symlink `<ns>.<table>` (split at the last `.`), else the storage name `<warehouse>/<ns>/<table>` (three non-empty segments; warehouse = catalog); snapshot ID, row/file counts and bytes (`outputStatistics` or `inputStatistics`), field names; `self_reference` for an input that is also an output of the event (OR across events). Per field the newest event's non-empty value; MERGE likewise (`event_time` greatest).
- **lineage_column** (insert-only, key `run_id, output_namespace, output_name, output_field, input_namespace, input_name, input_field, transformation_type, transformation_subtype`): one row per output field, input field and transformation (none: empty type and subtype); input tables resolved from the run's own datasets (joined once per run and dataset), else from the storage name; `self_reference` when the input dataset is the output dataset.
- Replays, reordered and repeated events give the same rows. Each stream reads bronze with `streaming-skip-delete-snapshots` (a reset's delete).

## Gold (LR-24 to LR-26)
- **lineage_table_latest** (key `catalog, namespace, table_name`): the latest write (output with a row count; newest event time, then run ID) with its run, job, Airflow DAG and task, state, snapshot, counts, columns; `writes`, `first_written_at`; input tables of that write without `self_reference`.
- **lineage_column_latest** (key `catalog, namespace, table_name, column_name`): each column of the latest write's schema with the input columns and transformations of the latest run (by run state time, then run ID) that reported non-`self_reference` lineage for it.
- Incremental: each gold table's watermark is its `source_loaded_at`; the high-water mark is the silver tables' latest commit time (snapshot metadata); tables with silver runs, datasets or columns loaded in (watermark, high-water] are recomputed and MERGEd; columns a table no longer has are deleted by markers in the MERGE source.

## Views (LR-22, LR-23)
Read silver only; names, counts, states and durations; table edges without `self_reference` or unresolved tables; refresh `START` in the past, every 12 hours, at 07:15 and 19:15 (hourly at minute 15 before 2026-12-22).

## Reset (LR-28)
Only when `confirm` equals the environment: per existing table `DELETE FROM` then `expire_snapshots` (retain the empty current snapshot); delete `<checkpoint_path>/lineage`.

## Properties
P-1 object keys round-trip and a changed segment is refused; P-7 SQL never keeps a secret value. The silver SQL's behaviour (order independence, resolution, columns, skipped rows) is tested on real DataFrames in `tests/spark/`.
