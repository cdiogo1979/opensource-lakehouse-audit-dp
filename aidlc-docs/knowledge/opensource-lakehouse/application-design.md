# Application Design — opensource-lakehouse-audit-dp (repository level)

This repository is the **`audit` data product** of the `opensource-lakehouse-infra` platform: the lakehouse's audit and observability data, one subproject per audited source. It holds workflow declarations, Spark workloads (Jupytext notebooks), shared audit logic, StarRocks materialized views, non-secret configuration and tests; the platform builds and runs the DAGs. Subproject designs: [`../starrocks/application-design.md`](../starrocks/application-design.md), [`../polaris/application-design.md`](../polaris/application-design.md), [`../airflow/application-design.md`](../airflow/application-design.md), [`../lineage/application-design.md`](../lineage/application-design.md). It started as a copy of the `opensource-lakehouse-sample-dp` template (sample and tpch subprojects removed, 2026-11-25). History: the [StarRocks Query Audit](../../archive/20261125-starrocks-query-audit/intent-summary.md) [Polaris Catalog Audit](../../archive/20261126-polaris-catalog-audit/intent-summary.md) , [Airflow Job Audit](../../archive/20261130-airflow-job-audit/intent-summary.md) [Spark Lineage Audit](../../archive/20261202-spark-lineage-audit/intent-summary.md) and [Audit Semantic Models](../../archive/20261203-audit-semantic-models/intent-summary.md) intent archives.

## Platform contract
| This repository | The platform (`opensource-lakehouse-infra`) |
|---|---|
| `workflows/<project>/<name>.json` (workflow JSON v1) | The `lakehouse_dags` factory builds `<bundle>-<name>` DAGs; Git bundles `audit-main` (prod) and `audit-uat` (uat) from `data-products/audit.yaml` |
| `notebooks/workload/<project>/<layer>/*.py` | One Spark container per DAG run, the bundle mounted read-only; `spark-submit` per task |
| `notebooks/common/` helpers, including `audit_sql.py`, `polaris_audit.py`, `airflow_audit.py`, `lineage_audit.py`, `spark_frames.py` and `reset_tables.py` | `lakehouse_spark.create_spark_session` (catalogs, token, redaction, checkpoint keys); `lakehouse_starrocks.connect()` (StarRocks over TLS: the writer's token in Airflow, the user's password in Jupyter) |
| `configs/<env>.yml` | The writer token per run; Polaris-vended storage credentials; checkpoint keys; the StarRocks CA and address |
| `materialized_views/<project>/*.sql` | Deployed to UAT and prod as the writer at the start of each bundle run |
| `semantic_models/<project>/<project>.yml` (Apache Ossie `0.3.0.dev0`) | Not deployed yet: the platform's semantic-model deployer (paused intent `20261130-metabase-semantic-model`) is to publish them to the BI tool and the AI agent, rewriting `lakehouse.audit_lh` per environment |
| `dags/lakehouse.py` (fixed stub) | The CI validator `lakehouse-validate-workflows`, the shared Python 3.10 lock |
| `requirements.txt` (no extras today) | Installed per Airflow run and with `lakehouse-install-requirements` in Jupyter |
| reads `starrocks_audit_db__.starrocks_audit_tbl__` | AuditLoader capture into that 7-day staging table; `platform_sources.starrocks_audit` grants |
| reads `polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}` (config `polaris_audit_source`) | Polaris persists catalog events and Iceberg scan and commit reports (30 days); read-only views over TLS through the StarRocks JDBC catalog `polaris_audit`; `platform_sources.polaris_audit` grants (`USAGE` and `SELECT` on `audit_export`) |
| reads `airflow_audit.audit_export.{airflow_dag_runs, airflow_task_instances, airflow_task_instance_history, airflow_log}` (config `airflow_audit_source`) | Read-only views over Airflow's metadata database over TLS through the StarRocks JDBC catalog `airflow_audit`, dropped and re-created around each `start-airflow`; `platform_sources.airflow_audit` grants |
| reads `s3a://lakehouse-lineage/` (config `lineage_source`) | OpenLineage events of every Spark session (`create_spark_session`, platform extension `lakehouse-openlineage-streaming`), one JSON per object, 30 days; `platform_sources.spark_lineage` mounts a read-only key for the bucket |
| `copy_task` in bronze | `LAKEHOUSE_JOB_NAME=<dag_id>.<task_id>` in each submit task's environment |

## Product
- Namespaces `audit_lh`, `audit_lhuat`, `audit_lhdev`; buckets `bucket-audit`, `-uat`, `-dev`; MV databases named like the namespaces; writer `srv-audit-writer`; groups `role-audit-owner`, `-developer`, `-analyst`, `-writer`.
- Access (`data-products/audit.yaml`): owners and developers read the namespaces (full SQL text); analysts have `none` on every namespace and read only the prod MV database (masked views); `platform_sources.starrocks_audit`, `polaris_audit`, `airflow_audit` and `spark_lineage` read for owner, developer and writer.

## Subprojects and layers
- Each subproject has the same folder name under `workflows/`, `notebooks/workload/`, `materialized_views/` and `aidlc-docs/knowledge/`: today `starrocks` (layers `bronze/`, `silver/`, `deploy/`, `ops/`), `polaris` and `airflow` (`bronze/`, `silver/`, `deploy/`, `ops/`) and `lineage` (`bronze/`, `silver/`, `gold/`, `deploy/`, `ops/`). Every subproject has a manual `<project>_reset` workflow (`ops/ops_reset_tables.py`); `starrocks` also has `starrocks_remove_duplicates` (`ops/ops_remove_duplicates.py`, `notebooks/common/dedup_tables.py`).
- Notebook layer folders: `bronze/`, `silver/`, `gold/`, `ops/`, `deploy/`, `other/`, one level deep; a workflow's `entrypoint` is relative to `notebooks/workload/<project>/`.
- DAG IDs don't include the subproject, so workflow names are unique across the repository.
- Shared, source-independent logic lives in `notebooks/common/audit_sql.py` (pure Python: actors, scope, JSON, dedup, plus StarRocks SQL logic); source-specific logic in its own module (`polaris_audit.py`, `airflow_audit.py`), which imports the shared modules and never the reverse (`airflow_audit` reuses `polaris_audit`'s redaction and time helpers).
- Notebooks with the same file name in several subprojects (`bronze_ingestion.py`) are loaded by tests by path under unique module names (`tests/polaris/conftest.py`; `tests/airflow/airflow_testing.py`, a uniquely named module, since `from conftest import` resolves to the first subproject's conftest).

## Spark jobs (since 2026-12-02)
Silver jobs keep each micro-batch a DataFrame: never collected to the driver, no RDDs, no `createDataFrame` from local rows, no row counts, no cache (a cached batch hides its source from OpenLineage). Python-only rules run as Python UDFs (`spark_frames.py`; workers import `notebooks` through `PYTHONPATH` in Airflow and `job_runtime.ship_package` in Jupyter). `tests/spark/` (`scripts/verify/spark-tests.sh`, runtime image) checks the DataFrame code.

## Using the product (README)
The README opens with the product as a whole: what it answers, the four sources through bronze, silver and gold with their schedules, a table catalog, where to query each environment, checked example queries, the joins across sources (Spark application ID with Polaris `metadata.app-id`; lineage root DAG and task with `airflow_task_attempt`; `copy_task`; principals; snapshot IDs), and operations (load and view refresh minutes, catch-up windows, resets, limits). The platform side: `docs/reference/observability.md` in `opensource-lakehouse-infra`.

## Semantic models (since 2026-12-03)
One Apache Ossie `0.3.0.dev0` model per subproject, `semantic_models/<project>/<project>.yml` (`audit_starrocks`, `audit_polaris`, `audit_airflow`, `audit_lineage`), core spec only, with the pinned schema `semantic_models/ossie-schema.json`. The same file is meant to feed both the BI tool model and the AI agent.
- **Scope:** the silver tables and the lineage gold tables (owners and developers); no bronze; raw text columns left out (`payload`, `sql_text`, `sql`, `conf`, `command`, `extra`, `properties`, `metadata`, `filter_expression`), masked forms kept; copy columns hidden. Analysts (production views only) aren't served yet.
- **Sources** name production (`lakehouse.audit_lh.<table>`); the platform is to rewrite the prefix per environment. Joins across sources are text in each model's `ai_context`, since Ossie relationships stay inside one document.
- **Keeping them in step:** `tests/semantic_models/` fails when a model and the table definitions in `notebooks/common/` (columns, types, merge keys) differ, when SQL names a raw text column, or when an example reads another model's tables. A changed column is changed in the model in the same PR.
- **Data checks** (keys, joins, metrics, examples against an environment) are run by hand, not in the build or a deploy (decision 2026-12-03); no Jenkins StarRocks credential.

## Naming conventions (AGENTS.md)
Notebooks `<layer>_<action>.py`; bronze tables `<project>_<entity>_<source>_brz`; silver tables `<project>_<entity>`; table locations `<storage_path>/<catalog_name>/<database_name>/<table>`; workflows `<project>_<purpose>`; tasks `<target_table>_load`; checkpoints `<checkpoint_path>/<project>/<target_table>` (per source, `<checkpoint_path>/airflow/<source>`, where two streams feed one table); views `mv_<project>_<purpose>` or named for an aggregate's dimensions.

## Notebook standard
Title cell (purpose, inputs, effects); `## Initialization` (`# !lakehouse-install-requirements ~/work/opensource-lakehouse-audit-dp`, `# %run ../../../common/jupyter_environment_resolver.py`); `## Imports`; optional `## Task arguments` (`TASK_ARGS_DEFINITION`, `TASK_ARGS_VALUES`); the job's own sections; `## Execution` with only the `if __name__ == "__main__":` block, which stops Spark in `finally:`. A test checks the structure.

## Environments
`prod` (bundle `audit-main`), `uat` (`audit-uat`), `dev` (Jupyter only). Configs need `storage_path`, `database_name`, `catalog_name`, `checkpoint_path: s3ckpt://<bucket>/checkpoints`, `starrocks_audit_table`, `polaris_audit_source`, `airflow_audit_source` and `lineage_source`. There is one StarRocks instance, one Polaris and one Airflow, so every environment pulls the same real audit streams into its own namespace. No secrets or endpoints anywhere in the repository.

## Security alerts
Dependabot alerts cover `requirements.txt` and `requirements-dev.txt`; the shared environment and images are covered in the platform repository. Platform packages are never pinned or overridden here.

## Operational limits
- A DAG run's tasks share one Spark container (2 CPUs, platform `LAKEHOUSE_SPARK_RUN_CPUS`): `lineage_audit` (07:05 and 19:05, three tasks), `starrocks_audit` (08:20, 20:20), `airflow_audit` (09:35, 21:35) and `polaris_audit` (10:50, 22:50) run their tasks one after the other, twice a day, one source per hour (since 2026-12-22, to bound memory on one machine; hourly before).
- A first run after a new view file deploys no view whose silver table doesn't exist yet; the next run of any of the bundle's workflows (or `<bundle>-deploy_materialized_views`) does.
- A scheduled first load can start before the manual deploy has created its bronze tables; its task retry (5 minutes later) then succeeds.
- A Jupyter server has 2 GiB: one notebook with a Spark session at a time.
- The product writer can't drop tables or create namespaces.
- The platform doesn't limit concurrent runs of a DAG (no `max_active_runs`): after an outage, two catch-up runs can run a silver task at once through one checkpoint and insert rows twice (2026-12-02, `starrocks`); `starrocks_remove_duplicates` repairs it.
