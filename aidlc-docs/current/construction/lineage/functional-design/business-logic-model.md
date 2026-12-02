# Business Logic Model — `lineage`

## F1 Bronze (Spark SQL, LR-1 to LR-5)
```text
files <lineage_source>*/*/*/*/*.json  (new since checkpoint, <= 31 days)
  -> value (wholetext), _metadata.file_path, _metadata.file_modification_time
  -> object_key = path after the bucket; key fields by regexp (LR-4)
  -> event fields by get_json_object (LR-5); parse_error
  -> append to lineage_openlineage_event_s3_brz with copied_at, copy_task
```

## F2 Silver (driver, per stream, chunks of 20000)
```text
bronze rows without parse_error
  -> parse_event(payload)
  -> run_row | dataset_rows | column_rows (by stream)
  -> reduce per key in the chunk (LR-20)
  -> createDataFrame -> temp view -> MERGE (LR-18)
```

## F3 Run reduction (LR-9 to LR-11)
For two rows of one run: `started_at` = least, `ended_at` = greatest, state from the higher (`state_rank`, `state_time`), every other attribute = first non-null (stored before incoming). The MERGE applies the same rules with `least`, `greatest`, `CASE` and `coalesce`, so chunk and table reductions agree.

## F4 Dataset reduction (LR-14, LR-15)
Newer `event_time` wins per field when not null; `self_reference` = OR.

## F5 Gold
- table edges: inputs joined to outputs on `run_id` (action runs), without `self_reference` inputs or unresolved tables;
- column edges: `lineage_column` without `self_reference`;
- runs: `lineage_run` where `run_level = 'application'`.
