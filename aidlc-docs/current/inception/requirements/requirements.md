# Requirements — Airflow silver without `copy_task` (`20261204-airflow-silver-drop-copy-task`)

**Request:** "copy task makes no sense for me in the airflow audit , why do we have it there?" / "as part of airflow info , why do we need it?" / "i can confirm its ok , remove from the airflow".

**Why:** in the Airflow source, `copy_task` names our own loader, not the audited run. In each environment it has one value (`audit-<branch>-airflow_audit.airflow_audit_brz_load`), and that loader's runs are already rows of `airflow_dag_run` and `airflow_task_attempt`. Silver keeps one version per key, so the column can't help debug bronze versions either. Rows loaded before 2026-12-02 ~14:22 UTC hold the old value `bronze_ingestion`, which the user confirmed in production.

## Requirements

| # | Requirement |
|---|---|
| FR-1 | The silver tables `airflow_dag_run`, `airflow_task_attempt` and `airflow_audit_log` no longer have `copy_task`. Code: `SILVER_COLUMNS` and the silver row builders in `notebooks/common/airflow_audit.py`. |
| FR-2 | Existing silver tables in every environment lose the column **without a manual step**. Before merging, each `airflow_audit` silver run drops each retired column that is still present (`ALTER TABLE ... DROP COLUMN`, a metadata-only change in Iceberg). Tables that don't have the column are left alone. |
| FR-3 | Bronze is unchanged: the four `*_db_brz` tables keep `copy_task`, which still identifies the loading task or a manual Jupyter load. |
| FR-4 | The `audit_airflow` semantic model loses its three hidden `copy_task` fields and the instruction text that says silver rows carry it. |
| FR-5 | The README and `aidlc-docs/knowledge/airflow/` describe silver without `copy_task`. The general `copy_task` paragraph says that Airflow silver doesn't carry it. |
| NFR-1 | Hourly loads keep working across the change. Code and table change in the same run, so no run sees a mismatch. `max_active_runs = 1` rules out a concurrent old run. |
| NFR-2 | Spark jobs stay DataFrame-only. The column check reads table metadata (`spark.table(...).columns`), not data. |

## Decisions (recommended options, taken under the standing instruction)

| # | Question | Decision | Alternatives |
|---|---|---|---|
| D1 | Scope | **Airflow source only**, as requested. StarRocks, Polaris and lineage silver keep `copy_task`. | Drop it from silver for all four sources. |
| D2 | Bronze | **Keep** (FR-3). | Drop it there too. |
| D3 | How existing tables change | **Self-migrating silver run** (FR-2): no deploy notebook and no ordering with the merge. | A manual `ops/` notebook run between two hourly runs, in uat and then prod. |

## Out of scope
- Other sources' `copy_task`.
- Backfilling or rewriting data. Dropping the column removes its values, and no other column changes.
