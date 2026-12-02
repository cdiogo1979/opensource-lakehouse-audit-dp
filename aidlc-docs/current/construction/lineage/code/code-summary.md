# Code Summary — `lineage`

## Files
| Component | Files |
|---|---|
| L1 shared logic | `notebooks/common/lineage_audit.py` |
| L2–L4 notebooks | `notebooks/workload/lineage/{deploy/deploy_bronze_tables.py, bronze/bronze_ingestion.py, silver/silver_processing.py}` |
| L5 gold | `materialized_views/lineage/mv_lineage_table_edge_day.sql`, `mv_lineage_column_edge_day.sql`, `mv_lineage_run_day.sql` |
| L6 workflows | `workflows/lineage/lineage_audit.json`, `lineage_deploy.json` |
| L7 config | `configs/{dev,uat,prod}.yml` (`lineage_source`) |
| L8 tests | `tests/lineage/{conftest.py, lineage_testing.py, lineage_events.py, test_lineage_audit.py, test_lineage_notebooks.py, test_lineage_workflows_and_views.py}`; `tests/airflow/test_airflow_workflows_and_views.py` (four hourly loads) |
| Docs | `README.md`, `AGENTS.md` |

## Verification
- `pytest`: 489 passed locally (Python 3.14) and in `python:3.10-slim` (CI's Python); code quality (ruff, black, flake8, bandit) passes; the platform's workflow validator: 8 workflows, 16 views OK.
- Real-Spark smoke run (runtime image `local/lakehouse-spark-runtime:3.5.9_1.10.2`, local Hadoop Iceberg catalog, the three notebooks unchanged except for local paths) on 699 real event files from `lakehouse-lineage` plus 2 broken ones:
  - bronze: 701 rows (699 parsed, one `invalid_key`, one `invalid_event`); a second run appends nothing;
  - silver: 216 runs (69 application, 147 action, all `COMPLETE`, every one with its Airflow root), 221 dataset rows (147 outputs, 74 inputs, all inputs `self_reference`), 536 column rows (all `DIRECT IDENTITY`, all `self_reference`);
  - replay after deleting the silver checkpoints: identical tables.

## Fixes found by the smoke run
1. **Event times with 1 or 2 fraction digits** (`11:35:47.12Z`) are refused by Python 3.10's `fromisoformat` (accepted by 3.11+, so local tests passed): `event_timestamp` normalizes the fraction; such runs had no state before. Tests added.
2. **Duration in the MERGE**: `CAST(timestamp AS DOUBLE)` subtraction differed from Python in the last digits, so a replay changed rows; the MERGE now uses `unix_micros` (exact, as Python).

## Deviations from the design
- AD-8 said `polaris_audit` helpers would be reused; only `audit_sql` (`redact_credentials`, `to_int`, `utc_naive`) is needed.
- P-3 holds when the newest event carries the dataset values (the final event does); FD LR-15 notes the edge case.

## Finding for gold
Every current Spark job either builds DataFrames from collected rows (bronze) or merges a stream micro-batch (`foreachBatch` silver), so all inputs are `self_reference` and the gold edge views will be empty until jobs read their sources as tables. Runs, datasets (outputs with snapshots and counts) and `mv_lineage_run_day` are populated.

## Changes during Build and Test (FR-5, FR-6)
- **Gold tables**: `notebooks/workload/lineage/gold/gold_processing.py` (task `lineage_latest_load`, third in `lineage_audit`) keeps `lineage_table_latest` and `lineage_column_latest`, incrementally (LR-24 to LR-26). StarRocks views for the latest lineage were tried and dropped at the user's request (tables, incremental).
- **`copy_task`**: `notebooks/common/job_runtime.copy_task` in all four bronze notebooks; platform side: the DAG factory's `LAKEHOUSE_JOB_NAME` (platform PR #10, commit f1d16a3).
- **Reset**: `notebooks/common/reset_tables.py`, `notebooks/workload/<project>/ops/ops_reset_tables.py` and `workflows/<project>/<project>_reset.json` for all four subprojects; `streaming-skip-delete-snapshots` on all four silver streams.
- **Tests**: `tests/lineage/test_lineage_gold.py`, `tests/workload_foundation/test_reset_and_copy_task.py`; `tests/starrocks/test_silver_processing.py` (stream option). 519 passed (Python 3.14 and 3.10); code quality passes; validator: 12 workflows, 16 views.
- **Real-Spark smoke run** (701 files): gold 64 tables and 860 columns; a second run changes nothing; after a full silver re-merge the recompute is identical; the reset refuses another environment, empties all six tables (one snapshot left), and the fresh reload gives identical tables. Two fixes from it: `LATERAL VIEW` placement (Spark requires it after the joins) and writes defined by row count (stream reads appeared as writes of bronze tables).

## Change after Build and Test: DataFrame-only silver jobs, no counts (2026-12-02)
User: "colecting to pandas and then creating a dataframe is not the desired process, also it should be read as rdd , stick to dataframe" (scope: all audit silvers + TPC-H; Python logic as UDFs) / "doing counts on dataframes being processed , is highly inificnent ... for elt jobs dont care about number of rows read and written".
- **lineage silver**: built-in Spark SQL (`from_json` with `EVENT_SCHEMA`, `explode`, `max_by`/`min`/`bool_or` reductions in `lineage_audit.SILVER_SQL`); only `redact_sql` is a Python UDF. On 701 real events: identical rows to the previous implementation for all three tables.
- **starrocks, polaris, airflow silver**: the shared Python enrichment as struct-returning UDFs (`audit_sql.silver_event_rows`, `polaris_audit.silver_row`, `airflow_audit.silver_row`), dedup by window (`spark_frames.first_per_key`), MERGE from a temp view.
- **No counts or collects**: silver logs micro-batches only; gold merges without collecting changed tables (delete markers in SQL) and takes its high-water mark from Iceberg snapshot metadata; reset doesn't count. No caching (a cached batch hides bronze from OpenLineage's inputs; tested).
- **Workers import the package**: `job_runtime.ship_package` (`addPyFile`) for Jupyter.
- **Tests**: unit 500 passed (Python 3.14 and 3.10); `tests/spark/` 14 passed in the runtime image (`scripts/verify/spark-tests.sh`), which found two defects (sort expressions in `first_per_key`, a DECIMAL `duration_seconds`), fixed.
