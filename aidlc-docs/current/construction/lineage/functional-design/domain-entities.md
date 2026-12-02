# Domain Entities — `lineage`

## Bronze `lineage_openlineage_event_s3_brz`
`object_key` STRING, `product` STRING, `environment` STRING, `object_date` DATE, `root_run_id` STRING, `event_time` TIMESTAMP, `event_type` STRING, `run_id` STRING, `job_namespace` STRING, `job_name` STRING, `payload` STRING, `parse_error` STRING, `file_modified_at` TIMESTAMP, `copied_at` TIMESTAMP, `copy_task` STRING.

## Silver `lineage_run` (key `run_id`, partition `event_date`)
`run_id`, `event_date` DATE, `product`, `environment`, `root_run_id` (folder), `job_namespace`, `job_name`, `run_level`, `job_type`, `processing_type`, `parent_run_id`, `parent_job_name`, `root_job_name`, `root_dag_id`, `root_task_id`, `application_id`, `app_name`, `spark_user`, `spark_version`, `openlineage_version`, `sql`, `state`, `state_rank` INT, `state_time` TIMESTAMP, `started_at` TIMESTAMP, `ended_at` TIMESTAMP, `duration_seconds` DOUBLE, `first_copied_at` TIMESTAMP, `loaded_at` TIMESTAMP, `copy_task`.

## Silver `lineage_dataset` (key `run_id, direction, dataset_namespace, dataset_name`, partition `event_date`)
`run_id`, `direction` (`input`/`output`), `dataset_namespace`, `dataset_name`, `event_date`, `product`, `environment`, `job_name`, `catalog`, `namespace`, `table_name`, `storage_layer`, `file_format`, `snapshot_id`, `row_count` BIGINT, `file_count` BIGINT, `size_bytes` BIGINT, `field_names`, `self_reference` BOOLEAN, `event_time` TIMESTAMP, `first_copied_at`, `loaded_at`, `copy_task`.

## Silver `lineage_column` (insert-only, partition `event_date`)
`run_id`, `output_namespace`, `output_name`, `output_field`, `input_namespace`, `input_name`, `input_field`, `transformation_type`, `transformation_subtype`, `event_date`, `product`, `environment`, `job_name`, `output_catalog`, `output_table_namespace`, `output_table`, `input_catalog`, `input_table_namespace`, `input_table`, `transformation_description`, `masking` BOOLEAN, `self_reference` BOOLEAN, `first_copied_at`, `loaded_at`, `copy_task`.

## Gold tables (Iceberg, not partitioned, LR-24 to LR-26)
- `lineage_table_latest` (key `catalog, namespace, table_name`): `product`, `environment`, `last_written_at`, `last_run_id`, `last_job_name`, `last_dag_id`, `last_task_id`, `last_state`, `last_snapshot_id`, `last_row_count`, `last_file_count`, `last_size_bytes`, `columns`, `writes`, `first_written_at`, `input_table_count`, `input_tables`, `source_loaded_at`, `loaded_at`.
- `lineage_column_latest` (key `catalog, namespace, table_name, column_name`): `product`, `environment`, `table_last_written_at`, `input_column_count`, `input_columns`, `transformations`, `lineage_run_id`, `lineage_job_name`, `lineage_seen_at`, `source_loaded_at`, `loaded_at`.

## Gold views (StarRocks, partitioned by `event_date`, refreshed at minute 15)
- `mv_lineage_table_edge_day`: `event_date`, `product`, `environment`, input `catalog`/`namespace`/`table`, output `catalog`/`namespace`/`table`, `runs`, `jobs`, `last_seen`.
- `mv_lineage_column_edge_day`: `event_date`, `product`, `environment`, input table and field, output table and field, `transformation_type`, `transformation_subtype`, `runs`, `last_seen`.
- `mv_lineage_run_day`: `event_date`, `product`, `environment`, `root_dag_id`, `app_name`, `runs`, `completed`, `failed`, `unfinished`, `avg_duration_seconds`, `max_duration_seconds` (application runs).

## Properties (PBT-01, partial: pure functions)
| Id | Property |
|---|---|
| P-1 | `parse_object_key` round-trips every valid key and returns None for any key with a changed segment |
| P-2 | Run reduction is order-independent: any permutation or repetition of a run's events gives the same run row |
| P-3 | Dataset reduction is order-independent when the newest event carries the values (the final event), never replaces a known value with null; `self_reference` is monotone |
| P-4 | Parsing arbitrary text or JSON never raises (LR-21) |
| P-5 | Storage-name resolution round-trips `<catalog>/<namespace>/<table>` and rejects other shapes |
| P-6 | Column rows: one per (output field, input field, transformation), at least one per input field; keys never null |
| P-7 | `sql` never contains a value after `password`/`secret`/`token`-style keys or `IDENTIFIED BY` |
