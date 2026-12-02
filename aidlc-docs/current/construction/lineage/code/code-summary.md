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
