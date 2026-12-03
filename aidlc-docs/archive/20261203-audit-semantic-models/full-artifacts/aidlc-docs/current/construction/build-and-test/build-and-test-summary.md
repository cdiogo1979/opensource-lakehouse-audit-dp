# Build and Test — `20261203-audit-semantic-models`

| Check | Result |
|---|---|
| Ossie validator (`validation/validate.py`, apache/ossie `43b84be`), four models | Passed |
| `tests/semantic_models/` (29 tests) and full `pytest` | 540 passed |
| `scripts/verify/spark-tests.sh` (includes the Iceberg deduplication test) | 15 passed |
| `scripts/code_quality.sh all` | Passed |
| Production checks, read-only, run by the user (`run_checks.sh`) | All 72 metrics and 21 examples run and return rows; Polaris, Airflow and lineage keys unique; 6 of 7 relationships fully resolve |
| Finding: StarRocks silver duplicates (987 events, 105 table accesses; two concurrent catch-up runs on 2026-12-02 11:18) | Removed with `starrocks_remove_duplicates` in prod (TR-8); re-check 2026-12-03: 0 duplicate keys in both tables (16,031 and 3,586 rows) |
| Finding: 42 Airflow log entries of runs Airflow deleted | Expected; noted in `audit_airflow` |

Not done (by decision, TR-7): data checks in the build or a deploy. Open outside this intent: the platform DAG factory doesn't limit concurrent runs (`max_active_runs`), which caused the duplicates.
