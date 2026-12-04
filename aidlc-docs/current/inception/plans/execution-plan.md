# Execution Plan — `20261204-airflow-silver-drop-copy-task`

## Stages
- **Execute:**
  - Code Generation: schema, silver migration step, semantic model, tests, README.
  - Build and Test: unit tests, the Spark Iceberg test of the drop, the Ossie validator, code quality.
  - Deploy handoff: the PR text. No deploy steps, because the hourly silver run migrates the tables (D3).
- **Skip:**
  - User Stories: one column removed, with no new user flow.
  - Application Design and Units: one existing component, `job-audit`.
  - Functional Design: the rule change is small and is recorded directly in the canonical `job-audit.md` at closure.
  - NFR and Infrastructure: nothing new.

## Canonical knowledge impact
| Path | Action | Reason |
|---|---|---|
| `aidlc-docs/knowledge/airflow/functional-design/job-audit.md` | UPDATE | The silver columns lose `copy_task`; a new rule that silver drops retired columns on its next run |
| `aidlc-docs/knowledge/airflow/application-design.md` | RETAIN | No change at component level |
| `aidlc-docs/knowledge/opensource-lakehouse/application-design.md` | RETAIN | `copy_task` stays the bronze convention |
| Other subprojects' knowledge | RETAIN | Out of scope (D1) |

## Sequence
1. `notebooks/common/airflow_audit.py`: the silver copy columns without `copy_task`, and `RETIRED_SILVER_COLUMNS`.
2. `notebooks/workload/airflow/silver/silver_processing.py`: drop retired columns after `CREATE TABLE IF NOT EXISTS`.
3. Tests: column lists, the merge SQL, and the drop step (present and absent; Iceberg on local Spark).
4. `semantic_models/airflow/airflow.yml` and README.
5. Rollout: merge to uat, where the next hourly uat run migrates and the user checks; then the promotion PR to main, where prod migrates the same way.
