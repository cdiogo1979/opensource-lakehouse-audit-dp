# Open Source Lakehouse Audit

This repository is the **`audit` data product**: the lakehouse's audit and observability data. Each audited source is a subproject that lands that source's records as Iceberg tables (bronze, silver) and serves curated StarRocks views (gold). The first source is StarRocks itself: every query, login and platform action executed in StarRocks ([`starrocks`](#subprojects)). The second is Polaris: every catalog call and every Iceberg table read and write reported to it, by Spark (Jupyter, Airflow) and StarRocks ([`polaris`](#polaris-polaris-catalog-audit)). The third is Airflow: every DAG run, task try and audit log entry, for every product's workflows ([`airflow`](#airflow-airflow-job-audit)). The fourth is Spark lineage: the tables and columns every Spark session reads and writes, from the platform's OpenLineage events ([`lineage`](#lineage-spark-lineage)). Later sources (RustFS object access) follow the same pattern. The product as a whole, how to query it and how to join its sources: [The product at a glance](#the-product-at-a-glance).

Like every data product repository, it holds Spark code, environment settings and the declarations of its Airflow workflows, but no DAG-building logic, infrastructure or credentials: the lakehouse platform ([`opensource-lakehouse-infra`](https://github.com/cdiogo1979/opensource-lakehouse-infra)) turns the workflow declarations into Airflow DAGs, runs them in Spark containers, and gives each run the product's write credentials.

| Environment | Namespace (Polaris catalog) | Bucket | MV database | Airflow bundle |
|---|---|---|---|---|
| `prod` | `audit_lh` (`lakehouse`) | `bucket-audit` | `audit_lh` | `audit-main` (branch `main`) |
| `uat` | `audit_lhuat` (`lakehouse_uat`) | `bucket-audit-uat` | `audit_lhuat` | `audit-uat` (branch `uat`) |
| `dev` | `audit_lhdev` (`lakehouse_dev`) | `bucket-audit-dev` | `audit_lhdev` | none (Jupyter) |

The same code runs in two places:
- **Airflow**: scheduled or manual runs of the production (`main`) and UAT (`uat`) branches.
- **Jupyter**: interactive development with the `dev` settings.

**Contents**
1. [The product at a glance](#the-product-at-a-glance)
2. [Using the data](#using-the-data)
3. [Operating the product](#operating-the-product)
4. [What lives where](#what-lives-where)
5. [How a run works](#how-a-run-works)
6. [Repository layout](#repository-layout)
7. [Workflow JSON reference](#workflow-json-reference)
8. [The DAG stub](#the-dag-stub)
9. [Writing an entry point](#writing-an-entry-point)
10. [Python packages](#python-packages)
11. [Configs and environments](#configs-and-environments)
12. [Working in Jupyter](#working-in-jupyter)
13. [CI in Jenkins](#ci-in-jenkins)
14. [Materialized views](#materialized-views)
15. [Subprojects](#subprojects)
16. [How-to](#how-to)
17. [Security alerts](#security-alerts)
18. [Limits](#limits)

## The product at a glance

The platform records what happens in it; this product turns those records into tables that answer, for every data product and environment:
- **who read or changed what**: every StarRocks statement and the tables it referenced, every Polaris catalog call (create, drop, grant), every Spark scan and commit of an Iceberg table, with the user or service behind it;
- **how the pipelines ran**: every Airflow DAG run and task try (state, duration, delay, who triggered it, with which arguments), retries and failures, and Airflow's audit log of CLI and UI actions;
- **where data comes from**: the tables each Spark job reads and writes and the column lineage between them, linked to the Airflow task that ran the job.

Owners and developers of this product query the tables; analysts see only the production views, without statement text, argument values or commands. The platform side (what is captured, how long, the grants, and how to investigate problems): [Observability](https://github.com/cdiogo1979/opensource-lakehouse-infra/blob/main/docs/reference/observability.md).

```text
Platform capture                                  This product (each environment: audit_lh, audit_lhuat, audit_lhdev)
StarRocks AuditLoader (7 days)   --:20 starrocks--> starrocks_audit_event_fe_brz --> starrocks_audit_event, starrocks_audit_table_access --> mv_starrocks_*
Polaris events + Iceberg reports  --:50 polaris---> polaris_*_pg_brz (3)          --> polaris_catalog_event, polaris_scan_report, polaris_commit_report --> mv_polaris_*
  (30 days)
Airflow metadata views (kept)     --:35 airflow---> airflow_*_db_brz (4)          --> airflow_dag_run, airflow_task_attempt, airflow_audit_log --> mv_airflow_*
OpenLineage bucket (30 days)      --:05 lineage---> lineage_openlineage_event_s3_brz --> lineage_run, lineage_dataset, lineage_column
                                                                                    --> lineage_table_latest, lineage_column_latest (gold tables) + mv_lineage_*
```

Text alternative: four platform sources (StarRocks's AuditLoader table, Polaris's events and reports, Airflow's metadata views, the OpenLineage bucket) are pulled twice a day, one source at a time (lineage at 07:05 and 19:05, StarRocks at 08:20 and 20:20, Airflow at 09:35 and 21:35, Polaris at 10:50 and 22:50), into bronze tables, merged into silver tables, and served as StarRocks materialized views (refreshed twice a day, after their load) and, for lineage, as two gold Iceberg tables.

### Table catalog

| Subproject | Table or view | Layer | One row per | Kept |
|---|---|---|---|---|
| `starrocks` | `starrocks_audit_event_fe_brz` | bronze | AuditLoader row as pulled | in the product (source: 7 days) |
| | `starrocks_audit_event` | silver | statement, login or logout (`event_key`); SQL masked, credentials redacted | in the product |
| | `starrocks_audit_table_access` | silver | statement and referenced table | in the product |
| | `mv_starrocks_user_day`, `_product_day`, `_table_day`, `_slow_failed`, `_login_day` | gold views | day and dimension | refreshed twice a day |
| `polaris` | `polaris_catalog_event_pg_brz`, `polaris_scan_report_pg_brz`, `polaris_commit_report_pg_brz` | bronze | source row as pulled | in the product (source: 30 days) |
| | `polaris_catalog_event` | silver | catalog event (`BEFORE_`/`AFTER_`) | in the product |
| | `polaris_scan_report`, `polaris_commit_report` | silver | Iceberg scan or commit report; `metadata` holds the Spark `app-id` | in the product |
| | `mv_polaris_table_read_day`, `_table_write_day`, `_catalog_change`, `_principal_day` | gold views | day and dimension | refreshed twice a day |
| `airflow` | `airflow_dag_run_db_brz`, `airflow_task_instance_db_brz`, `airflow_task_history_db_brz`, `airflow_log_db_brz` | bronze | view row version as pulled | in the product (source: kept by Airflow) |
| | `airflow_dag_run`, `airflow_task_attempt` | silver | DAG run; task try (latest version) | in the product |
| | `airflow_audit_log` | silver | audit log entry | in the product |
| | `mv_airflow_run_day`, `_task_failure_day`, `_user_action_day`, `_failed_run` | gold views | day and dimension; failed run | refreshed twice a day |
| `lineage` | `lineage_openlineage_event_s3_brz` | bronze | OpenLineage event file | in the product (source: 30 days) |
| | `lineage_run`, `lineage_dataset`, `lineage_column` | silver | run; run, direction and dataset; run, column edge and transformation | in the product |
| | `lineage_table_latest`, `lineage_column_latest` | gold tables | table written by Spark; its column | updated twice a day, incrementally |
| | `mv_lineage_table_edge_day`, `_column_edge_day`, `_run_day` | gold views | day and edge; day and app | refreshed twice a day |

Every environment loads the platform-wide records (one StarRocks, one Polaris, one Airflow, one lineage bucket) into its own namespace, so each holds every product's activity: filter on `data_product` / `environment` (or `catalog`, `product`, `environment` for lineage; `lakehouse` is production, `lakehouse_uat` uat, `lakehouse_dev` dev).

## Using the data

**Where**: in StarRocks (DBeaver or any MySQL client, or `lakehouse_starrocks.connect()` in Jupyter) as an owner or developer of this product, through the Polaris catalog of the environment: `lakehouse.audit_lh.<table>` (production), `lakehouse_uat.audit_lhuat.<table>`, `lakehouse_dev.audit_lhdev.<table>`; or with Spark in Jupyter. Analysts query the production views in the MV database `audit_lh` in `default_catalog`. The examples below use production and were run against real data.

**Who read a table** (StarRocks statements):
```sql
SELECT user, actor_type, statement_category, count(*) AS statements, max(event_time) AS last_seen
FROM lakehouse.audit_lh.starrocks_audit_table_access
WHERE ref_table = 'tpch_orders' AND event_date >= current_date() - INTERVAL 7 DAY
GROUP BY user, actor_type, statement_category ORDER BY statements DESC;
```

**Who wrote a table** (Iceberg commits from Spark, with the Spark application):
```sql
SELECT event_time, principal, engine, operation, added_records, get_json_string(metadata, '$.app-id') AS app_id
FROM lakehouse.audit_lh.polaris_commit_report
WHERE catalog_name = 'lakehouse' AND namespace = 'default_lh' AND table_name = 'tpch_orders'
ORDER BY event_time DESC LIMIT 20;
```

**Failed runs and their failed tries** (last day):
```sql
SELECT dag_id, run_id, state, run_after, duration_seconds FROM lakehouse.audit_lh.airflow_dag_run
WHERE failed AND event_date >= current_date() - INTERVAL 1 DAY ORDER BY run_after DESC;

SELECT dag_id, task_id, try_number, state, duration_seconds FROM lakehouse.audit_lh.airflow_task_attempt
WHERE failed AND event_date >= current_date() - INTERVAL 1 DAY ORDER BY start_date DESC;
```

**Slowest queries** (masked SQL only):
```sql
SELECT event_time, user, statement_category, query_time_ms, scan_rows, sql_masked FROM lakehouse.audit_lh.starrocks_audit_event
WHERE is_query AND event_date >= current_date() - INTERVAL 1 DAY ORDER BY query_time_ms DESC LIMIT 20;
```

**What a workflow writes, and from which tables** (latest lineage):
```sql
SELECT catalog, namespace, table_name, last_task_id, last_written_at, input_tables
FROM lakehouse.audit_lh.lineage_table_latest
WHERE last_dag_id = 'default-main-tpch_medallion' ORDER BY table_name;
```

**Where each column of a table comes from**:
```sql
SELECT column_name, input_columns, transformations FROM lakehouse.audit_lh.lineage_column_latest
WHERE catalog = 'lakehouse' AND namespace = 'default_lh' AND table_name = 'tpch_orders' ORDER BY column_name;
```

### Joining sources

| Join | On | Example |
|---|---|---|
| A Spark run and its Iceberg scans and commits | `lineage_run.application_id` = `get_json_string(polaris_scan_report.metadata, '$.app-id')` (same for commit reports) | below |
| A Spark run and its Airflow task try | `lineage_run.root_dag_id`, `root_task_id` = `airflow_task_attempt.dag_id`, `task_id`, with `started_at` inside the try | below |
| A row and the task that copied it | `copy_task` (`<dag_id>.<task_id>`; `bronze_ingestion` for rows loaded before 2026-12-02) = the Airflow task; StarRocks, Polaris and lineage rows (Airflow silver has no `copy_task`) | `airflow_task_attempt` |
| A person's or service's activity across engines | StarRocks `user`, Polaris `principal`, Airflow `triggering_user` / `actor`, with `actor_type` (`person`, `product_writer`, `platform_service`, `scheduler`) | |
| A lineage write and its Iceberg commit | `lineage_dataset.snapshot_id` = `polaris_commit_report.snapshot_id` | |

```sql
-- A workflow's Spark runs with the scans they made
SELECT r.app_name, r.root_task_id, s.table_name, s.result_data_files, s.total_file_size_bytes
FROM lakehouse.audit_lh.lineage_run r
JOIN lakehouse.audit_lh.polaris_scan_report s ON get_json_string(s.metadata, '$.app-id') = r.application_id
WHERE r.run_level = 'application' AND r.root_dag_id = 'default-main-tpch_medallion'
ORDER BY s.event_time DESC;

-- Spark time inside each Airflow try
SELECT r.root_task_id, r.state AS spark_state, r.duration_seconds AS spark_seconds, t.try_number, t.state AS task_state, t.duration_seconds AS task_seconds
FROM lakehouse.audit_lh.lineage_run r
JOIN lakehouse.audit_lh.airflow_task_attempt t
  ON t.dag_id = r.root_dag_id AND t.task_id = r.root_task_id AND r.started_at BETWEEN t.start_date AND t.end_date
WHERE r.run_level = 'application' AND r.root_dag_id = 'default-main-tpch_medallion'
ORDER BY r.started_at DESC;
```

## Semantic models

Each source has an [Apache Ossie](https://github.com/apache/ossie) `0.3.0.dev0` model (core spec only, no vendor extensions) in `semantic_models/<project>/<project>.yml`. A model describes the source's tables for a BI tool and an AI text-to-SQL agent: what each table and column means, how the tables join, the usual measures, and example questions with checked SQL.

| Model | Tables | Joins | Measures (examples) |
|---|---|---|---|
| `audit_starrocks` | `starrocks_audit_event`, `starrocks_audit_table_access` | table access → event | queries, failed queries, failure rate, querying users, bytes scanned, query time, slow queries, logins, failed logins, table accesses |
| `audit_polaris` | `polaris_catalog_event`, `polaris_scan_report`, `polaris_commit_report` | none (compare tables by catalog, namespace and name) | catalog calls and changes, scans, bytes planned, manifest skip rate, commits, records and bytes added and removed, retried commits |
| `audit_airflow` | `airflow_dag_run`, `airflow_task_attempt`, `airflow_audit_log` | task try → run, log entry → run (`dag_id`, `run_id`) | runs, failed runs, success rate, run time, queue time, start delay, task tries, failed and retried tries, user actions |
| `audit_lineage` | `lineage_run`, `lineage_dataset`, `lineage_column`, `lineage_table_latest`, `lineage_column_latest` | datasets and column edges → run; latest table → its last run; latest column → latest table | Spark sessions, failed sessions, Spark time, tables read and written, rows written, column edges, tables without inputs |

- **For whom**: the silver tables and the lineage gold tables, which owners and developers read. Analysts, who read only the production views, aren't served by these models yet.
- **Left out on purpose**: bronze tables, and the columns holding raw text or payloads (`payload`, `sql_text`, the lineage `sql`, `conf`, `command`, `extra`, `properties`, `metadata`, `filter_expression`). Their masked forms are in (`sql_masked`, `filter_masked`, `conf_argument_names`). This keeps an agent's prompts and answers on masked data; it isn't access control. Copy columns (`copy_task`, `first_copied_at`, `loaded_at`) are hidden fields.
- **Joins across sources** (the Spark application ID with Polaris reports, lineage runs with Airflow tries, users across engines) are described in each model's `ai_context` text only: Ossie relationships stay inside one model. See [Joining sources](#joining-sources).
- **Environments**: sources and example SQL name production (`lakehouse.audit_lh.<table>`); the platform rewrites that prefix to the environment's catalog and namespace when it deploys a model (uat from the `uat` branch, prod from `main`). Nothing deploys the models yet: that is the platform's semantic-model deployer.
- **Changing a table**: add, rename or drop the column in the model too. `tests/semantic_models/` fails when a model and the table definitions in `notebooks/common/` differ, when a key isn't the table's merge key, or when a model names a raw text column. For the full Ossie checks (SQL parsing, references), run the Ossie validator from a clone of apache/ossie: `uv run validation/validate.py <path>/semantic_models/<project>/<project>.yml`.

## Operating the product

| Source | Load (Airflow, `audit-main-` / `audit-uat-`) | Views refresh | Catch-up after an outage | First deployment |
|---|---|---|---|---|
| `starrocks` | `starrocks_audit` at 08:20 and 20:20 | 08:35 and 20:35 | up to the staging table's 7 days | `starrocks_deploy` |
| `polaris` | `polaris_audit` at 10:50 and 22:50 | 11:05 and 23:05 | up to 30 days | `polaris_deploy` |
| `airflow` | `airflow_audit` at 09:35 and 21:35 | 09:45 and 21:45 | everything (Airflow keeps its rows) | `airflow_deploy` |
| `lineage` | `lineage_audit` at 07:05 and 19:05 (bronze, silver, gold) | 07:15 and 19:15 | up to 30 days | `lineage_deploy` |

- **Schedule**: twice a day (UTC), 12 hours apart, one source per hour so only one source's Spark runs (prod and uat) are active at a time; a time missed while the platform was down runs once when it comes back (`catchup` is off), and the watermark or checkpoint picks up everything since the last run.
- **Views** refresh twice a day, 10 to 15 minutes after their subproject's load; a view whose source table doesn't exist yet is deployed by the next run after it does.
- **Fresh load**: the manual `<project>_reset` workflows empty a subproject's tables and checkpoints ([details](#fresh-load-of-a-subproject-project_reset)).
- **Reprocessing one silver table**: delete only its checkpoint (`<checkpoint_path>/<project>/<table or source>`); merges are idempotent.
- **Failed runs**: each task retries once after 5 minutes; the next scheduled run catches up from its watermark or checkpoint. Runs that fail together after the machine slept with `The provided token has expired` need Polaris restarted (platform [Observability](https://github.com/cdiogo1979/opensource-lakehouse-infra/blob/main/docs/reference/observability.md#failures-after-the-machine-slept)).
- **Known limits across sources**: StarRocks audit beyond 7 days is lost if the product stops pulling; Polaris doesn't record its `CHECK_EXISTS_TABLE` calls or a table-creating write's commit report; jobs that build DataFrames from fetched or generated rows (this product's bronze pulls, TPC-H bronze) have no upstream lineage; run arguments are as triggered (secret-named keys redacted).

## What lives where

| This repository | The lakehouse platform |
|---|---|
| `workflows/<project>/*.json`: which DAGs exist, their tasks, order, schedule, arguments, retries and timeouts | Turning each workflow into an Airflow DAG (the `lakehouse_dags` factory) |
| `notebooks/workload/<project>/*.py`: the Spark jobs, also usable as notebooks | Starting one Spark container per DAG run, with this repository mounted read-only |
| `notebooks/common/`: config loading, argument parsing, Spark session start-up | Issuing the product's short-lived write token to each run, through the token broker |
| `configs/`: non-secret settings per environment (storage path, catalog, database) | The Git bundles that Airflow reads from this repository (`<product>-main`, `<product>-uat`) |
| `dags/lakehouse.py`: a fixed two-line stub | The Jenkins jobs that check this repository, and the workflow validator they use |
| `requirements.txt` (optional): extra Python packages for this repository's code | The shared Python 3.10 environment (pandas, numpy, pyarrow, PyYAML, requests, ...) and the lock that pins it, the same in Airflow and Jupyter |

Nothing in this repository holds a password, key, or token, and nothing should.

## How a run works

1. **Bundles**: the platform's data product file names this repository in its `repo` block. Airflow then keeps two Git bundles of it:
   - `<product>-main` tracks the production branch (`main` for `audit`) and runs in environment `prod`;
   - `<product>-uat` tracks the UAT branch (`uat`) and runs in environment `uat`.

   Each bundle checks out `dags/`, `workflows/`, `notebooks/`, `configs/` and the files at the repository root (such as `requirements.txt`), and refreshes about every 5 minutes.
2. **DAGs**: Airflow parses `dags/lakehouse.py`, which asks the platform to build one DAG per `workflows/<name>.json`. The DAG ID is `<bundle>-<name>`, for example `audit-uat-starrocks_audit`. The platform's token broker relies on that prefix to pick the product's writer, so DAG IDs are never chosen in this repository.
3. **Each DAG has the same fixed shape**:

   ```text
   create_cluster ─▶ install_requirements ─▶ validate_environment ─▶ submit_<task> … (in runs_after order) ─▶ stop_cluster ─▶ verify_workloads_succeeded
   ```

   - `create_cluster` registers the run with the token broker and starts one Spark container. The container mounts the run's exact bundle commit at `/opt/lakehouse-bundle`, read-only.
   - `install_requirements` installs this repository's `requirements.txt` into the container, constrained by the platform's lock (see [Python packages](#python-packages)). Without a `requirements.txt` it does nothing. It retries twice, 30 seconds apart; if it still fails, no task runs.
   - `validate_environment` loads the environment's config inside that container with this repository's own `notebooks/common/config_loader.py`.
   - Each `submit_<task>` runs one entry point with `spark-submit --master local[*]` as its own Spark application. Tasks without `runs_after` start together; the others wait for their predecessors.
   - `stop_cluster` always runs, even after failures. It removes the container and revokes the run's token.
   - `verify_workloads_succeeded` succeeds only if every task succeeded.
4. **Credentials**: the container gets only a short-lived token for the product's writer user and a way to renew it during the run. Spark reads and writes Iceberg tables through the Polaris catalog, and the storage credentials come from Polaris. Everything a run does is within the product's own namespaces and buckets.
5. **Versions**: code, configs and workflows always come from the same commit, the one recorded for that run.

## Repository layout

```text
workflows/                 One JSON file per Airflow DAG (see the reference below), per subproject
  starrocks/                 subproject "starrocks" (StarRocks query audit; see Subprojects)
    starrocks_audit.json       twice a day (08:20, 20:20): StarRocks audit log into bronze, then the two silver tables
    starrocks_deploy.json      manual: creates the bronze table
  polaris/                   subproject "polaris" (Polaris catalog audit; see Subprojects)
    polaris_audit.json         twice a day (10:50, 22:50): Polaris events and scan and commit reports into bronze, then silver
    polaris_deploy.json        manual: creates the three bronze tables
  airflow/                   subproject "airflow" (Airflow job audit; see Subprojects)
    airflow_audit.json         twice a day (09:35, 21:35): changed DAG runs and task tries and new audit log rows into bronze, then silver
    airflow_deploy.json        manual: creates the four bronze tables
  lineage/                   subproject "lineage" (Spark lineage; see Subprojects)
    lineage_audit.json         twice a day (07:05, 19:05): new OpenLineage event files into bronze, then runs, datasets and column lineage into silver
    lineage_deploy.json        manual: creates the bronze table
  <project>/<project>_reset.json  manual, irreversible: empties a subproject's tables and checkpoints for a fresh load
dags/
  lakehouse.py             The platform stub: the only file allowed in dags/
notebooks/
  common/                  Shared helpers for Airflow runs and Jupyter:
    config_loader.py         load and validate configs/<env>.yml (and configs/<product>/<env>.yml)
    cli.py                   --environment, --config-dir, task arguments (parse_task_args)
    job_runtime.py           start_spark_job(): config, then the platform's Spark session
    jupyter_environment_resolver.py   Jupyter start-up: the clone, the environment, spark and config (%run)
    audit_sql.py             audit logic shared by every source: SQL tokenizer, credential redaction,
                             literal masking, statement categories, actors, product scope, table names
    polaris_audit.py         the Polaris source's contracts, row mapping, operation categories, filter masking
    airflow_audit.py         the Airflow source's contracts, row mapping, DAG scope, actors, redaction, latest version
    lineage_audit.py         the Spark lineage source's contracts, object keys, event parsing, dataset resolution, run reduction
    reset_tables.py          empties a subproject's tables and checkpoints for a fresh load
  workload/                Spark jobs (Jupytext py:percent files, also notebooks), per subproject
    starrocks/               the entry points of workflows/starrocks/, in layer folders
      bronze/bronze_ingestion.py            pulls new StarRocks audit rows into bronze (watermark minus a lookback)
      deploy/deploy_bronze_table.py         creates or checks the bronze table
      silver/silver_processing.py           streams bronze into silver, insert-only
      ops/ops_generate_sample_events.py     dev only, optional: synthetic audit rows in the dev bronze table
    polaris/                 the entry points of workflows/polaris/
      bronze/bronze_ingestion.py            pulls new Polaris events and reports into the three bronze tables
      deploy/deploy_bronze_tables.py        creates or checks the three bronze tables
      silver/silver_processing.py           streams each bronze table into silver, insert-only
    airflow/                 the entry points of workflows/airflow/
      bronze/bronze_ingestion.py            pulls changed runs and tries and new audit log rows into the four bronze tables
      deploy/deploy_bronze_tables.py        creates or checks the four bronze tables
      silver/silver_processing.py           streams each bronze table into silver: runs and tries upserted, the log insert-only
    lineage/                 the entry points of workflows/lineage/
      bronze/bronze_ingestion.py            streams new event files from the lineage bucket into bronze
      deploy/deploy_bronze_tables.py        creates or checks the bronze table
      silver/silver_processing.py           streams bronze into the three silver tables: runs and datasets merged, columns insert-only
      gold/gold_processing.py               keeps the latest lineage per table and per column (incremental)
    <project>/ops/ops_reset_tables.py       every subproject: empties its tables and checkpoints (workflow <project>_reset)
materialized_views/        StarRocks materialized views, deployed by the platform to UAT and prod, per subproject
  starrocks/                 mv_starrocks_user_day, _product_day, _table_day, _slow_failed, _login_day
  polaris/                   mv_polaris_table_read_day, _table_write_day, _catalog_change, _principal_day
  airflow/                   mv_airflow_run_day, _task_failure_day, _user_action_day, _failed_run
  lineage/                   mv_lineage_table_edge_day, _column_edge_day, _run_day
semantic_models/           Semantic models as Apache Ossie documents, one per subproject (<project>/<project>.yml)
  ossie-schema.json          pinned Ossie 0.3.0.dev0 JSON schema, used by the tests
configs/                   Non-secret settings: dev.yml, uat.yml, prod.yml, optional <product>/<env>.yml
tests/                     pytest and Hypothesis tests: workload_foundation/ (shared helpers), starrocks/, polaris/, airflow/, lineage/, semantic_models/
scripts/code_quality.sh    lint, flake8, bandit (used by CI)
Jenkinsfile                CI checks (no deployment)
requirements.txt           Extra Python packages for the workload code, on top of the platform's set (none today)
requirements-dev.txt       Test and lint tools
AGENTS.md                  Rules for coding agents working here, including the subproject layout
aidlc-docs/                AI-DLC records: the active intent (current/), canonical knowledge, closed intents (archive/)
```

**Subprojects**: workflows and their notebooks are grouped by subproject, with the same folder name under `workflows/` and `notebooks/workload/` (here `starrocks`). A workflow in `workflows/<project>/` runs entry points from `notebooks/workload/<project>/`.

**Layers inside a subproject's notebooks** (workflows have none): `notebooks/workload/<project>/` may hold the medallion layer folders `bronze/` (raw ingestion), `silver/` (cleaned or conformed data), `gold/` (curated, consumption-ready data), plus `ops/` (operational notebooks run as needed: migrations, data patches, maintenance), `deploy/` (deployment of assets the pipelines don't create, such as views) and `other/` (notebooks that fit no medallion layer). A workflow names a layer notebook as `"entrypoint": "silver/silver_processing.py"` or `"deploy/deploy_bronze_table.py"`. Only these six folders, one level deep:

```text
notebooks/workload/<project>/
  bronze/      silver/      gold/      ops/      deploy/      other/
```
 DAG IDs don't include the subproject (`audit-uat-starrocks_audit`), so workflow names are unique across the repository. Shared code stays in `notebooks/common/`. To add a subproject, create both folders; see [AGENTS.md](AGENTS.md).

## Workflow JSON reference

One file per DAG: `workflows/<project>/<name>.json`. A complete example:

```json
{
  "apiVersion": "lakehouse.local/workflow/v1",
  "name": "daily_sales",
  "description": "Load yesterday's sales, then refresh the summary.",
  "schedule": "0 3 * * *",
  "tags": ["sales"],
  "tasks": [
    {
      "name": "load_sales",
      "entrypoint": "load_sales.py",
      "args": ["--source", "sales_raw", "--days", "1"],
      "retries": 2,
      "retry_delay_seconds": 300,
      "execution_timeout_seconds": 3600
    },
    {"name": "refresh_summary", "entrypoint": "refresh_summary.py", "runs_after": ["load_sales"]}
  ]
}
```

**Workflow fields**

| Field | Required | Type and limits | Meaning |
|---|---|---|---|
| `apiVersion` | yes | exactly `lakehouse.local/workflow/v1` | The contract version |
| `name` | yes | 1–100 of `a-z A-Z 0-9 _ . -`, not starting with `.`; must equal the file name | DAG name; the DAG ID is `<bundle>-<name>` |
| `schedule` | yes | `null`, or a cron expression or preset (`@daily`), at most 100 characters | `null` means manual runs only |
| `description` | no | printable text, at most 500 characters | Shown in Airflow; a default names the tasks |
| `tags` | no | at most 10 distinct tags of `a-z A-Z 0-9 _ . : -` (1–50 characters) | Extra Airflow tags; the bundle name and `spark` are always added, and `spark` may not be listed |
| `tasks` | yes | 1–50 tasks | See below |

**Task fields**

| Field | Required | Type and limits | Meaning |
|---|---|---|---|
| `name` | yes | as workflow `name`; unique in the workflow | Task ID `submit_<name>` |
| `entrypoint` | yes | a `.py` file name that exists in `notebooks/workload/<project>/`, or `<layer>/<file>.py` for a notebook in a layer folder (`bronze`, `silver`, `gold`, `ops`, `deploy`, `other`) | The job to run; one file may serve several tasks |
| `runs_after` | no | list of other task names in this workflow, default `[]` | Wait for these tasks; no task may wait for itself, and the order may not loop |
| `args` | no | list of at most 50 strings (each 1–500 printable characters), default `[]` | Passed to the entry point after `--` (see [entry points](#writing-an-entry-point)) |
| `retries` | no | integer 0–10 | Airflow retries for this task |
| `retry_delay_seconds` | no | integer 0–3600; only with `retries` ≥ 1 | Wait between retries |
| `execution_timeout_seconds` | no | integer 1–86400 | Fail the task if it runs longer |

- **Strict checking**: any unknown field, wrong type, or out-of-range value is an error. For example, `true` isn't accepted as a number, and `"command"` isn't a field.
- **One bad file stops the whole bundle**: if any file in `workflows/` is invalid, Airflow shows a single import error for `dags/lakehouse.py` that lists every problem by file and field. None of that bundle's DAGs load until it's fixed, so CI checks the files before they're merged.
- **No templates**: `args` are passed exactly as written. Airflow templates such as `{{ ds }}` aren't rendered, because a template could read Airflow's connections and variables. A scheduled job that needs a date should work it out itself, for example yesterday in UTC.

## The DAG stub

`dags/lakehouse.py` must contain exactly this:

```python
# Airflow DAGs for this repository, built by the lakehouse platform from workflows/*.json.
from lakehouse_dags import load_workflows

load_workflows(globals(), __file__)
```

- **Never edit the stub, and don't add other files to `dags/`**. CI refuses both. Declare DAGs in `workflows/` instead.
- **The comment matters**: Airflow only parses files that mention both "airflow" and "DAG".
- **No workflows**: a repository without `workflows/` simply has no DAGs.

## Writing an entry point

An entry point is a Python file in `notebooks/workload/<project>/` or one of its layer folders. In Airflow it's started as:

```text
spark-submit --master local[*] /opt/lakehouse-bundle/notebooks/workload/<project>/<entrypoint> \
    --environment <prod|uat> --config-dir /opt/lakehouse-bundle/configs [-- <args…>]
```

Use the shared helpers rather than parsing `sys.argv` yourself:

```python
from notebooks.common.cli import parse_task_args
from notebooks.common.job_runtime import start_spark_job

TASK_ARGS_DEFINITION = {"date": {"required": True}, "mode": {"default": "append"}}

spark, config = start_spark_job("load_sales")  # reads --environment and --config-dir; dev in Jupyter
arguments = parse_task_args(TASK_ARGS_DEFINITION)     # {"date": "2026-11-10", "mode": "append"}
```

- **Who does what**: the platform starts the Spark session (the Polaris catalogs, your run's or your own token, redaction) with its `lakehouse_spark` module, which both platform images provide. This repository keeps its configuration: every key of `configs/<env>.yml` reaches the job.
- **`start_spark_job(app_name)`**:
  - parses `--environment` and `--config-dir`, or in Jupyter uses `LAKEHOUSE_ENVIRONMENT` (default `dev`);
  - loads the config (in Airflow, preferring the product folder; see below);
  - asks the platform for the session with the config's `catalog_name`, and returns `(spark, config)`. The Spark application is `<env>-<app_name>`.
- **Task arguments**: declare them once and read them with `parse_task_args(declaration)`:
  - **declaration**: each name maps to `{"required": True}`, `{"default": "<text>"}` or `{}`; `date` is the option `--date`, `scale_factor` is `--scale-factor`;
  - **sources**: the workflow task's `args` (after `--`) in Airflow; in Jupyter only the notebook's [`TASK_ARGS_VALUES` dict](#working-in-jupyter). Airflow never reads `TASK_ARGS_VALUES`: without `args`, a run gets the declared defaults;
  - **values are strings**, never converted or checked: check them in the job (with a `check_arguments` function);
  - **structural errors** (an unknown option, a missing required one, an option given twice or without a value) are reported together with the usage: the task exits with status 2 in Airflow, and the cell raises `TaskArgumentError` in Jupyter.

  `cli.task_args()` still returns the raw list after `--` (empty in Jupyter). Arguments are passed as a list and never go through a shell.
- **Environment variables** set in the Airflow container: `LAKEHOUSE_ENVIRONMENT` (`prod` or `uat`), `LAKEHOUSE_PRODUCT` (here `audit`), and `PYTHONPATH=/opt/lakehouse-bundle`, so `notebooks.common` imports work.
- **The same structure in every notebook**, as `## ` markdown sections:
  1. the title (`# `) and what the job does;
  2. **Initialization**: the two Jupyter cells below;
  3. **Imports**: imports and logging;
  4. the job's own sections (for example **Task arguments**, **Parsing**, **Merge**): settings and functions, no top-level work;
  5. **Execution**: only the `if __name__ == "__main__":` block that runs the job.

  CI checks this order.
- **Start every notebook with the Initialization section** (see [Working in Jupyter](#working-in-jupyter)): `# !lakehouse-install-requirements ~/work/opensource-lakehouse-audit-dp` and `# %run ../../../common/jupyter_environment_resolver.py` (from a layer folder), right after the title cell. CI checks that every file in `notebooks/workload/` has it.
- **Stop Spark at the end**: call `spark.stop()` in a `finally:` block. Put the run code under `if __name__ == "__main__":` so tests and notebooks can import the file without starting Spark.
- **Packages**: entry points run on the platform's Python 3.10 environment plus this repository's `requirements.txt`; see [Python packages](#python-packages).

## Python packages

Workload code runs on one Python environment, the same in Airflow's Spark containers and in the Jupyter kernel: **Python 3.10** with the platform's pinned packages, and PySpark 3.5.5 from the Spark installation.

- **The platform's packages**: PyYAML, requests, pandas, numpy, pyarrow, ipykernel, jupytext and ipywidgets, with their dependencies, at versions fixed by the platform's lock (`infra/workload-python/requirements.lock` in the platform repository). Other packages are not available unless this repository asks for them.
- **This repository's extras**: list them in `requirements.txt` at the repository root, one plain requirement per line, for example:

  ```text
  example-package==1.2.3  # which notebook uses it, and why
  ```

  - **Pin them** (`==`), so every run gets the same version.
  - **The platform's versions win**: the lock is always applied as a constraint. A requirement that needs a different version of a locked package (for example `pandas==2.2.2`, or `numpy>=2`) fails, in CI and in the run. Listing a locked package at its locked version is allowed and changes nothing.
  - **Allowed lines**: package names with optional extras (`requests[socks]`), version specifiers (`==`, `>=`, `<`, `~=`, ...), environment markers, and comments.
  - **Refused lines**: pip options (`-r`, `-e`, `-c`, `--index-url`, `--extra-index-url`, `--hash`, ...), URLs, paths and `name @ url` references, and `pyspark`, `py4j`, `pip`, `setuptools`, `wheel` (the platform provides them).
  - **Prebuilt wheels only**: every package, dependencies included, needs a wheel for CPython 3.10 on Linux **aarch64** with glibc 2.31 or older (`manylinux_2_17` to `manylinux_2_31`, or `manylinux2014`). Nothing is compiled. For example, `pytpch` 0.2.0 ships only an x86_64 wheel for glibc 2.34, so it can't be used here.
- **When they are installed**:
  - **Airflow**: by `install_requirements` at the start of every run, into that run's container only, from public PyPI. A run of a repository without `requirements.txt` needs no network for this. With extras, the install time is part of the run.
  - **Jupyter**: when you run `lakehouse-install-requirements` (see [Working in Jupyter](#working-in-jupyter)).
  - **CI**: `lakehouse-validate-workflows` checks the file against the lock for the platform's architecture, and the test stage installs it so the unit tests can use it.

## Configs and environments

| Environment | Used by | File |
|---|---|---|
| `prod` | Airflow, bundle `<product>-main` | `configs/<product>/prod.yml`, else `configs/prod.yml` |
| `uat` | Airflow, bundle `<product>-uat` | `configs/<product>/uat.yml`, else `configs/uat.yml` |
| `dev` | Jupyter only | `configs/dev.yml` |

- **Required keys**: `storage_path` (for example `s3a://bucket-audit/`, ending with `/`) and `database_name`, the product's namespace for that environment, here `audit_lh`, `audit_lhuat` or `audit_lhdev`.
  - **Usually present**: `catalog_name` (`lakehouse`, `lakehouse_uat` or `lakehouse_dev`).
  - **For streaming jobs**: `checkpoint_path`, `s3ckpt://<bucket>/checkpoints` in the environment's own bucket (`bucket-audit-dev`, `bucket-audit-uat`, `bucket-audit`). `s3ckpt://` is the platform's checkpoint filesystem; the platform mounts the key for it (Airflow: the run's environment; Jupyter: `dev`, for the product's owners and developers). Give each stream its own subpath, `<checkpoint_path>/<project>/<target_table>`.
  - **Other keys**: any other keys, including nested ones, are passed through to the job as read-only values.
- **Strict loading**: the loader refuses unknown environment names and never falls back from one environment to another. A missing file fails `validate_environment` before any task runs.
- **One repository, several products**: put each product's settings in `configs/<product>/`; Airflow uses them (the platform sets the product from the bundle). The `configs/<env>.yml` files are the fallback, and the only files Jupyter reads.
- **Your own settings**: add any keys you need, for example a source dataset that differs between `dev`, `uat` and `prod`; jobs read them from `config`.
- **The values must match the platform**: they have to be the product's namespaces and buckets from the platform's data product file. Access to anything else is refused by Polaris.
- **No secrets**: never put credentials, tokens or endpoints in configs.

## Working in Jupyter

1. Sign in to JupyterHub (<http://jupyterhub.localhost:8000>) with your platform account. You need to be a developer or analyst of the product.
2. Clone this repository into your workspace and open a file from `notebooks/workload/<project>/` (for example `notebooks/workload/starrocks/silver/`) as a notebook. Jupytext reads the `py:percent` format.
3. Run the **Initialization** section at the top of the notebook. Every notebook starts with it:

   ```python
   # %%
   # !lakehouse-install-requirements ~/work/opensource-lakehouse-audit-dp

   # %%
   # %run ../../../common/jupyter_environment_resolver.py
   ```

   In the `.py` file both lines are comments (Jupytext's convention), so `spark-submit` in Airflow skips them; opened in Jupyter they become a shell command and a `%run`.
   - The first cell installs this repository's `requirements.txt` extras. **After the first install in a server session, restart the kernel** and run all cells; later runs print `Nothing to add`.
   - The second cell finds the clone that holds the notebook, selects `dev`, and starts Spark with **your own** identity, so you see and write only what your groups allow (for a developer, read in `prod` and `uat`, write in `dev`). It defines `spark` and `config`.
4. Run the rest of the notebook.

The path `~/work/opensource-lakehouse-audit-dp` assumes the clone is in `~/work`, as in step 2; adjust it if you cloned elsewhere.

**Another environment**: run `%env LAKEHOUSE_ENVIRONMENT=uat` (or `prod`) before the Initialization section. A kernel that already has a session needs a restart to switch.

**Task arguments in Jupyter**: set them in the notebook's `TASK_ARGS_VALUES` dict, under the Task arguments section, next to the declaration, then run the job's cells:

```python
# The arguments this job accepts, in Airflow and in Jupyter
TASK_ARGS_DEFINITION = {"entity": {"required": True}, "scale_factor": {"default": "0.01"}}

# Jupyter only: this run's values (Airflow uses the workflow's args)
TASK_ARGS_VALUES = {"entity": "orders", "scale_factor": "0.1"}
```

Values are strings, as Airflow passes them; a name left out takes its default. A name that isn't declared, a non-string value, or a missing required argument raises `TaskArgumentError` with the usage line. Only Jupyter reads `TASK_ARGS_VALUES`, so the committed example never affects an Airflow run.

**The kernel**: the only kernel is **Lakehouse (Python 3.10)**, with the same packages as Airflow runs. Notebooks saved with an older kernel open with it.

**This repository's extras** (`requirements.txt`): the Initialization section installs them; you can also run the command in a JupyterLab terminal, then restart the kernel:

```bash
cd ~/work/opensource-lakehouse-audit-dp        # your clone
lakehouse-install-requirements        # or: lakehouse-install-requirements path/to/clone
```

The packages go to `~/.local/lakehouse/python3.10`, which lasts only for the current server session (only `~/work` is kept across restarts): **rerun the command after every server start**. Running the command for another repository adds its packages too. When the platform's lock changes, the command asks you to rerun it with `--reset`, which empties that folder first.

`workflows/` and `dags/` play no part in Jupyter. An entry point that works in Jupyter with `dev` should behave the same in Airflow with `uat` and `prod`, apart from data and permissions.

## CI in Jenkins

The platform creates a folder named after the product in Jenkins (<http://127.0.0.1:8090>), with two multibranch jobs running this `Jenkinsfile`:

| Job | Builds | Checks for changes |
|---|---|---|
| `<product>_ci` | `main` and `uat` | every 5 minutes |
| `<product>_cd` | every branch of this repository with an open pull request (not forks) | every 30 minutes |

The pipeline stages are:
1. install the test dependencies, and `requirements.txt` constrained by the platform's lock;
2. compile `dags` and `notebooks`;
3. **validate workflows** (`lakehouse-validate-workflows .`): the platform's own rules for `workflows/*.json`, the exact stub, and nothing else in `dags/`, then `requirements.txt` against the platform's lock (it lists the packages it would add);
4. Ruff and Black, Flake8, and Bandit, in parallel;
5. pytest.

CI doesn't deploy anything: Airflow picks up merged changes from Git by itself.

## Materialized views

StarRocks materialized views speed up queries on the product's tables (StarRocks rewrites matching queries to read them). They travel like code:

1. **Develop and test in dev**: create the view by hand in the dev MV database (`audit_lhdev`, over `lakehouse_dev.audit_lhdev` tables; your developer role may author there), query it, refresh it.
2. **Declare it**: save the statement as `materialized_views/<project>/<name>.sql`, the file name being the view name (`mv_<project>_<purpose>`), with `${mv_database}`, `${catalog}` and `${namespace}` in place of the dev names. One statement per file, starting `CREATE MATERIALIZED VIEW ${mv_database}.<name>`; no other statement and no other placeholder. CI (`lakehouse-validate-workflows`) checks this.
3. **Merge to `uat`, then `main`**: every Airflow run of the bundle starts with the platform's `deploy_materialized_views` task, and `<bundle>-deploy_materialized_views` runs it on demand. It fills in the environment's names and, as the product's writer, creates new views, replaces changed ones (swapped in without a gap), drops the ones whose file you removed, and leaves the rest alone. A view whose source table doesn't exist yet is skipped until a later run.

The deploy adds `lakehouse-mv sha256=...` to the front of each view's comment; it uses that to tell its views from hand-made ones. Deployed views belong to the writer, so they keep refreshing whoever leaves the product. Details: the platform's [data products reference](https://github.com/cdiogo1979/opensource-lakehouse-infra/blob/main/docs/reference/data-products.md#promoting-materialized-views).

## Subprojects

### `starrocks`: StarRocks query audit

Every audit event of the shared StarRocks instance (queries, logins, and platform activity such as materialized-view refreshes and the reconcilers' grants), landed twice a day. Built by intent `20261125-starrocks-query-audit`; the design is in `aidlc-docs/current/` until the intent closes, then in `aidlc-docs/knowledge/starrocks/`.

```text
StarRocks FE --AuditLoader (platform)--> staging table starrocks_audit_db__.starrocks_audit_tbl__ (7 days)
  --starrocks_audit at 08:20 and 20:20, task 1: bronze_ingestion.py (watermark - 30 min, credentials redacted)--> bronze starrocks_audit_event_fe_brz
  --task 2: silver_processing.py--> starrocks_audit_event, starrocks_audit_table_access
  --views refresh at 08:35 and 20:35--> mv_starrocks_* (masked only)
```

There is one StarRocks instance, so every environment (prod, uat and dev) pulls the same real audit stream into its own bronze table.

| Layer | Table or view | What it holds |
|---|---|---|
| bronze | `starrocks_audit_event_fe_brz` | The staging rows as pulled: `query_id`, `event_time` (UTC), `payload` (the row as canonical JSON, credentials redacted), `copied_at`, `copy_task` (the Airflow task, see [`copy_task`](#fresh-load-of-a-subproject-project_reset)). Append-only; a row can appear twice (the 30-minute lookback). Created by `deploy/deploy_bronze_table.py` (Parquet, partitioned by day). |
| silver | `starrocks_audit_event` | One row per event (`event_type` `query`, `connection` (login), `disconnection` (logout), or `unparsed`), keyed by `event_key` (the query ID, or a hash of the payload). User and actor type (`person`, `product_writer`, `platform_service`), statement category (`SELECT`, `DML`, `DDL`, `ADMIN`, `METADATA`, `SESSION`, `OTHER`), data product and environment, state and `failed`, timings and scan counts, `digest`, `sql_masked` (literals as `?`, comments removed), `sql_text` (full, credentials as `'***'`), `payload` (redacted). Partitioned by `event_date`. |
| silver | `starrocks_audit_table_access` | One row per event and table its SQL names (best effort), with the table's data product and environment. |
| gold | `mv_starrocks_user_day` | Queries, failures, scanned rows and bytes, query time per day, user, actor type, environment (metadata and session statements left out). |
| gold | `mv_starrocks_product_day` | Queries, failures, distinct users, scanned bytes, query time per day, data product, environment, category. |
| gold | `mv_starrocks_table_day` | Accesses and distinct users per day and table. |
| gold | `mv_starrocks_slow_failed` | The last 30 days of failed queries and queries of 60 s or more, with masked SQL and digest only. |
| gold | `mv_starrocks_login_day` | Successful and failed logins per day, user and client address (empty if the audit log records no connection events). |

- **Access**: owners and developers read the namespace, including `sql_text`; analysts read only the production MV database, whose views never select `sql_text` or `payload`.
- **Semantic model**: `semantic_models/starrocks/starrocks.yml` (`audit_starrocks`); see [Semantic models](#semantic-models).
- **Which product an event belongs to**: the session database (`<product>_lh`, `_lhuat`, `_lhdev`, namespace or MV database) first; otherwise the single product among the tables it names, or `multiple`.
- **Retention**: nothing deletes rows from bronze or silver. Only the slow/failed view keeps 30 days.
- **Shared logic**: `notebooks/common/audit_sql.py` (pure Python, tested with examples and Hypothesis properties in `tests/starrocks/`).
- **Connection to StarRocks**: the platform's `lakehouse_starrocks.connect()`: as the product writer (`srv-audit-writer`, with the run's token) in Airflow, as yourself in Jupyter (it asks for your StarRocks/LDAP password and never stores it). The writer and the audit product's owners and developers need `SELECT` on the staging table, granted by the platform. Host, port and TLS come from the platform, never from this repository.
- **First deployment** (with the platform's audit intent): the platform applies `data-products/audit.yaml`, installs the AuditLoader plugin and the staging table, grants `SELECT` on it, and ships `lakehouse_starrocks`; run `audit-uat-starrocks_deploy` (then `audit-main-...`) to create bronze; `starrocks_audit` then runs twice a day and the views are deployed with the bundle.
- **In dev (Jupyter)**: run `deploy/deploy_bronze_table.py`, then `bronze/bronze_ingestion.py` (real audit rows; `lookback_minutes` in `TASK_ARGS_VALUES`), then `silver/silver_processing.py`; create views by hand in `audit_lhdev` from the files in `materialized_views/starrocks/`. Without StarRocks, `ops/ops_generate_sample_events.py` fills bronze with synthetic rows instead.
- **Operations**:
  - a failed task retries once after 5 minutes; the next scheduled run continues from the bronze watermark and the silver checkpoint;
  - missed runs are caught up automatically for gaps up to the staging table's 7 days; to re-read further back, run the bronze task with a larger `lookback_minutes` (up to 10080);
  - to reprocess everything, delete the checkpoint `<checkpoint_path>/starrocks/starrocks_audit_event` (only this one) and run `starrocks_audit`: the insert-only merge adds only missing rows;
  - `unparsed` rows (payload unreadable) are kept with the raw payload and counted in the run's summary log; gold views ignore them;
  - re-running `starrocks_deploy` is safe: it never alters an existing table and fails if the columns differ from the contract.
  - duplicate silver rows (two loads at once through one checkpoint, as two catch-up runs did on 2026-12-02): trigger the manual `starrocks_remove_duplicates` with `{"starrocks_remove_duplicates": {"confirm": "prod"}}` in `task_args` (`uat` in `audit-uat-...`), outside its load (08:20 to 08:30 and 20:20 to 20:30). It rewrites only the days that hold a duplicate key, keeps one row per key (for events the earliest `loaded_at`), and changes nothing when there are none (`notebooks/common/dedup_tables.py`).
- **Limits**: tables named in SQL are found by a tokenizer, not a full parser, so unusual syntax can be missed; audit rows older than the staging table's 7 days can't be pulled again.

### `polaris`: Polaris catalog audit

Every call to the Polaris catalog (loads, commits, creates, drops, renames; principals, roles and grants) and every Iceberg table read and write reported to Polaris, landed twice a day. Spark (Jupyter and Airflow) reports its scans and commits; StarRocks reports its scans as its catalog identity `service-account-srv-starrocks`. Built by intent `20261126-polaris-catalog-audit` with the platform's `20261126-polaris-audit-capture`; the design is in `aidlc-docs/current/` until the intent closes, then in `aidlc-docs/knowledge/polaris/`.

```text
Polaris --persisted by the platform (30 days)--> StarRocks catalog polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}
  --polaris_audit at 10:50 and 22:50, task 1: bronze_ingestion.py (per source: watermark - 30 min)--> *_pg_brz (3)
  --task 2: silver_processing.py--> polaris_catalog_event, polaris_scan_report, polaris_commit_report
  --views refresh at 11:05 and 23:05--> mv_polaris_* (no payloads, properties or filters)
```

There is one Polaris, so every environment (prod, uat and dev) pulls the same real stream into its own bronze tables.

| Layer | Table or view | What it holds |
|---|---|---|
| bronze | `polaris_catalog_event_pg_brz`, `polaris_scan_report_pg_brz`, `polaris_commit_report_pg_brz` | The view rows as pulled: id (`event_id` or `report_id`), `event_time` (UTC), `payload` (the row as canonical JSON), `copied_at`, `copy_task`. Append-only; a row can appear twice (the lookback). Created by `deploy/deploy_bronze_tables.py`. |
| silver | `polaris_catalog_event` | One row per event: a `BEFORE_` and an `AFTER_` row per call, sharing `request_id` (a call that failed or was denied has only the `before` row). `phase`, `operation`, `operation_category` (`read`, `write`, `ddl`, `admin`, `config`, `other`), principal and actor type, catalog, namespace, object, data product and environment, table UUID, location and snapshot, `properties` (JSON, secret-named keys as `***`), `payload`. |
| silver | `polaris_scan_report` | One row per scan: principal, actor type, engine, table, snapshot, `filter_expression` (as Iceberg sent it: values already replaced by `(hash-…)` or `(date-…)` placeholders), `filter_masked` (every value as `?`), projected columns, result files and bytes, manifests, planning time. |
| silver | `polaris_commit_report` | One row per commit: principal, actor type, engine, table, snapshot, operation (`append`, `overwrite`, `delete`, `replace`), files, records and bytes added, removed and total, duration, attempts. |
| gold | `mv_polaris_table_read_day` | Scans, result files, bytes and planning time per day, table, principal, actor type and engine. |
| gold | `mv_polaris_table_write_day` | Commits, records, files and bytes added and removed per day, table, principal, actor type and operation. |
| gold | `mv_polaris_catalog_change` | Catalog changes (`ddl` and `admin` calls), one row per call, with whether it completed. |
| gold | `mv_polaris_principal_day` | Calls, attempts and incomplete calls per day, principal, actor type, product, environment and category. |

- **Access**: owners and developers read the namespace; analysts read only the production MV database, whose views never select `payload`, `properties`, `metadata`, `filter_expression` or `filter_masked`.
- **Semantic model**: `semantic_models/polaris/polaris.yml` (`audit_polaris`); see [Semantic models](#semantic-models).
- **Connection**: the platform's `lakehouse_starrocks.connect()`, as for `starrocks`; the product file's `platform_sources.polaris_audit: read` gives the writer, owners and developers the catalog `polaris_audit` (config `polaris_audit_source`).
- **Shared logic**: `notebooks/common/polaris_audit.py` (pure Python, reusing `audit_sql`'s actors and scope; tested with examples and Hypothesis properties in `tests/polaris/`).
- **First deployment**: after the platform intent, run `audit-uat-polaris_deploy` (then `audit-main-...`) to create bronze; `polaris_audit` then runs twice a day and the views are deployed with the bundle. In dev (Jupyter): `deploy/deploy_bronze_tables.py`, `bronze/bronze_ingestion.py`, `silver/silver_processing.py`.
- **Operations**: a failed source doesn't stop the others, but fails the task (it retries once); missed runs are caught up for gaps up to Polaris's 30 days (`lookback_minutes` up to 43200); to reprocess a source, delete only its checkpoint `<checkpoint_path>/polaris/<silver table>`.
- **Limits**: some Polaris operations record only their `AFTER_` event (for example `LOAD_TABLE`), so `incomplete` in `mv_polaris_principal_day` counts only failures of operations that record both phases; Polaris doesn't record its `CHECK_EXISTS_TABLE` calls (platform filter) or a table-creating write's commit report; events still buffered when Polaris stops abruptly are lost; StarRocks scans name StarRocks' catalog identity, not the person who ran the query (that is in `starrocks`).

### `airflow`: Airflow job audit

Every Airflow DAG run and task try of every product's workflows (who or what triggered it, how it ended, how long it took and how late it started), and Airflow's audit log (task state changes, CLI commands, UI and API actions by user), landed twice a day. Built by intent `20261130-airflow-job-audit` with the platform's `20261130-airflow-audit-exposure`; the design is in `aidlc-docs/current/` until the intent closes, then in `aidlc-docs/knowledge/airflow/`.

```text
Airflow's metadata database --exposed by the platform--> StarRocks catalog airflow_audit.audit_export.{airflow_dag_runs, airflow_task_instances, airflow_task_instance_history, airflow_log}
  --airflow_audit at 09:35 and 21:35, task 1: bronze_ingestion.py (per source: changed since watermark - 30 min)--> airflow_*_db_brz (4)
  --task 2: silver_processing.py--> airflow_dag_run, airflow_task_attempt (latest version), airflow_audit_log (insert-only)
  --views refresh at 09:45 and 21:45--> mv_airflow_* (no argument values, extra, commands or hosts)
```

There is one Airflow, so every environment (prod, uat and dev) pulls the same real stream into its own bronze tables.

| Layer | Table or view | What it holds |
|---|---|---|
| bronze | `airflow_dag_run_db_brz`, `airflow_task_instance_db_brz`, `airflow_task_history_db_brz`, `airflow_log_db_brz` | The view rows as pulled: id (`id` or `task_instance_id`), `event_time` (the row's change time, UTC), `payload` (the row as canonical JSON), `copied_at`, `copy_task`. Append-only: a run or try is pulled again each time it changes, so bronze holds every version seen. Created by `deploy/deploy_bronze_tables.py`. |
| silver | `airflow_dag_run` | One row per run at its latest version: DAG, data product, environment and workflow (from `<product>-main\|uat-<workflow>`), run type, trigger, triggering user and actor type (`scheduler`, `person`, `product_writer`, `platform_service`), state, `failed`, times, run, queue and delay durations (seconds), `conf` (secret-named values as `***`), `conf_argument_names` (`task.argument`). |
| silver | `airflow_task_attempt` | One row per task try (current tries and earlier ones together) at its latest version: state, `attempted` (try > 0), `failed`, `retried`, times, duration, operator, pool, queue, host. Tasks that never ran (`upstream_failed`) are kept with `attempted = false`. |
| silver | `airflow_audit_log` | One row per audit log entry: event and `event_category` (`task_state`, `cli`, `user_action`), DAG and task, actor and actor type, `command` (CLI command line) and `extra`, both with secret values as `***`. Each silver table also has `payload`, `first_copied_at` and `loaded_at`, but no `copy_task`. |
| gold | `mv_airflow_run_day` | Runs, failed runs, average and longest duration and delay per day, DAG, run type, actor type and state. |
| gold | `mv_airflow_task_failure_day` | Attempts, failed and retried attempts, upstream failures per day, DAG and task. |
| gold | `mv_airflow_user_action_day` | CLI and UI/API actions per day, actor, actor type, event and product. |
| gold | `mv_airflow_failed_run` | One row per failed run, with argument names (never values) and the tasks with a failed try. |

- **Access**: owners and developers read the namespace; analysts read only the production MV database, whose views never select `conf`, `extra`, `command`, hostnames or `payload`.
- **Semantic model**: `semantic_models/airflow/airflow.yml` (`audit_airflow`); see [Semantic models](#semantic-models).
- **Connection**: the platform's `lakehouse_starrocks.connect()`, as for `starrocks`; the product file's `platform_sources.airflow_audit: read` gives the writer, owners and developers the catalog `airflow_audit` (config `airflow_audit_source`).
- **Latest version**: runs and tries change while they run, so silver upserts them on their natural key (run id; DAG, run, task, map index and try number), replacing a row only with a newer `updated_at`. `event_date` (the partition: the day the run was due, or the try's first known time) is set once and never updated.
- **Shared logic**: `notebooks/common/airflow_audit.py` (pure Python, reusing `audit_sql`'s actors and `polaris_audit`'s redaction; tested with examples and Hypothesis properties in `tests/airflow/`).
- **First deployment**: after the platform intent, run `audit-uat-airflow_deploy` (then `audit-main-...`) to create bronze; `airflow_audit` then runs twice a day and the views are deployed with the bundle. In dev (Jupyter): `deploy/deploy_bronze_tables.py`, `bronze/bronze_ingestion.py`, `silver/silver_processing.py`.
- **Operations**: a failed source doesn't stop the others, but fails the task (it retries once); missed runs are caught up from the watermark (Airflow keeps its rows); to reprocess a source, delete only its checkpoint `<checkpoint_path>/airflow/<source>` (`dag_run`, `task_instance`, `task_history`, `audit_log`: one per source, since two sources feed `airflow_task_attempt`). The platform's `start-airflow` drops and re-creates the views for about a minute; a run in that window fails and the next one catches up.
- **Limits**: a task that never ran (try 0) and is later scheduled as try 1 keeps a stale try-0 row; Airflow hides only the secrets it knows of in its audit log, and run arguments are as triggered (secret-named keys are redacted here); a DAG id outside `<product>-main|uat-<workflow>` has no product.

### `lineage`: Spark lineage

The tables and columns every Spark session reads and writes (Airflow runs and Jupyter, every product), with the Airflow DAG and task that ran it and the Spark application ID, landed twice a day. Built by intent `20261202-spark-lineage-audit` with the platform's `20261202-spark-openlineage-capture`; the design is in `aidlc-docs/current/` until the intent closes, then in `aidlc-docs/knowledge/lineage/`.

```text
Spark sessions (every product) --OpenLineage, by the platform--> RustFS bucket lakehouse-lineage (30 days)
  --lineage_audit at 07:05 and 19:05, task 1: bronze_ingestion.py (file stream, new files only)--> lineage_openlineage_event_s3_brz
  --task 2: silver_processing.py (three streams)--> lineage_run, lineage_dataset (merged), lineage_column (insert-only)
  --task 3: gold_processing.py (changed tables only)--> lineage_table_latest, lineage_column_latest
  --views refresh at 07:15 and 19:15--> mv_lineage_* (names, counts and states only)
```

There is one platform bucket, so every environment (prod, uat and dev) reads the same events into its own bronze table.

| Layer | Table or view | What it holds |
|---|---|---|
| bronze | `lineage_openlineage_event_s3_brz` | One row per event file: `object_key` and, from it, `product`, `environment`, `object_date`, `root_run_id` (the Airflow task attempt or Jupyter session); the event's time, type, run ID and job; `payload` (the event JSON); `parse_error` (`invalid_key`, `invalid_event`; such files are kept); `file_modified_at`, `copied_at`, `copy_task`. Append-only. Created by `deploy/deploy_bronze_tables.py`. |
| silver | `lineage_run` | One row per OpenLineage run: the application run of a Spark session (`run_level = 'application'`) or one action in it (`action`: a write or SQL statement). Job, parent run, root Airflow DAG and task (`root_dag_id`, `root_task_id`; null for Jupyter), `application_id` and `app_name`, the SQL text with credentials as `'***'`, final `state`, `started_at`, `ended_at`, `duration_seconds`. |
| silver | `lineage_dataset` | One row per run, direction (`input`, `output`) and dataset: `catalog`, `namespace`, `table_name`, the Iceberg `snapshot_id`, `row_count`, `file_count`, `size_bytes`, `field_names`, and `self_reference` (below). |
| silver | `lineage_column` | One row per run, output column, input column and transformation (`DIRECT`/`INDIRECT` with subtypes such as `IDENTITY`, `AGGREGATION`, `FILTER`), with the resolved tables and `self_reference`. |
| gold | `lineage_table_latest` (Iceberg table) | One row per table Spark wrote data to: its latest write (time, product and environment of the writing session, run, job, Airflow DAG and task, state, snapshot, rows, files, bytes, columns), the input tables of that write, the number of writes and the first write. |
| gold | `lineage_column_latest` (Iceberg table) | One row per column of each such table (its columns at the latest write): the input columns and transformations of the latest run that reported lineage for it, with that run and job. |
| gold | `mv_lineage_table_edge_day` | Input table → output table edges per day, product and environment, with runs, jobs and last seen. |
| gold | `mv_lineage_column_edge_day` | Input column → output column edges per day with transformation type and subtype and runs. |
| gold | `mv_lineage_run_day` | Spark application runs per day, product, environment, Airflow DAG and app name: completed, failed and unfinished runs, average and longest duration. |

- **Access**: owners and developers read the namespace; analysts read only the production MV database, whose views never select `sql`, `payload`, users or application IDs.
- **Semantic model**: `semantic_models/lineage/lineage.yml` (`audit_lineage`); see [Semantic models](#semantic-models).
- **Source**: the product file's `platform_sources.spark_lineage: read` makes the platform mount a read-only key for the bucket in this product's Airflow runs and its owners' and developers' Jupyter servers; the platform's Spark session sets it for that bucket only (config `lineage_source`).
- **Joins**: `lineage_run.application_id` is the `app-id` of the Polaris scan and commit reports (`polaris`); `root_dag_id`, `root_task_id` match `airflow_task_attempt` (`airflow`); `lineage_dataset.snapshot_id` matches Polaris commit reports.
- **Merges**: a run's events arrive in parts (START, RUNNING, COMPLETE): silver keeps the earliest start, the latest end, the most advanced state and every value once known; datasets keep newer values without blanking known ones; `event_date` (the partition: the day in the object key) is set once. Replays and reordered events give the same rows.
- **Latest lineage (gold tables)**: a write is an output with the row count Spark reports for data writes (a stream reading a table and `create_table` report none). Each run of `gold_processing.py` recomputes only the tables whose silver rows were merged since its watermark (`source_loaded_at`, per gold table) and merges them; columns a table no longer has are deleted. The gold tables are in the namespace, so analysts (MV database only) don't see them.
- **Shared logic**: `notebooks/common/lineage_audit.py` (pure Python, reusing `audit_sql`'s credential redaction; tested with examples and Hypothesis properties in `tests/lineage/`).
- **First deployment**: after the platform intent, run `audit-uat-lineage_deploy` (then `audit-main-...`) to create bronze; `lineage_audit` then runs twice a day and the views are deployed with the bundle. In dev (Jupyter): `deploy/deploy_bronze_tables.py`, `bronze/bronze_ingestion.py`, `silver/silver_processing.py`.
- **Operations**: a failed silver table doesn't stop the others, but fails the task (it retries once); missed runs are caught up for gaps up to the bucket's 30 days (the file stream accepts files up to 31 days old); to reprocess a silver table, delete only its checkpoint `<checkpoint_path>/lineage/<silver table>`; to re-read the bucket, delete `<checkpoint_path>/lineage/lineage_openlineage_event_s3_brz` (bronze then holds the files twice, which silver absorbs).
- **Limits**:
  - **Sources Spark doesn't report**: a DataFrame made from collected rows (`createDataFrame`: rows from an API, a JDBC read collected first, pandas) has no input: the starrocks, polaris and airflow bronze pulls (rows fetched from StarRocks) have no upstream. The silver jobs keep each micro-batch a DataFrame, and the platform's OpenLineage extension gives their writes column lineage from bronze (also through the Python UDFs, as `TRANSFORMATION` from every column the UDF reads). A `MERGE` target that is also read as input is still marked `self_reference` and left out of the gold edges.
  - The datasets of a run take, per field, the newest event's value that isn't empty.
  - The file stream lists the whole bucket each run (about 30 days of files).

### Fresh load of a subproject (`<project>_reset`)

Every subproject has a manual, irreversible workflow `<project>_reset` (`ops/ops_reset_tables.py`, logic in `notebooks/common/reset_tables.py`). It empties every bronze, silver and gold table of the subproject (`DELETE FROM`, then `expire_snapshots` so no stream can read the old files again) and deletes its checkpoints `<checkpoint_path>/<project>`; the next `<project>_audit` run then loads everything the source still holds. The tables, their schemas and the StarRocks views stay (the writer can't drop tables, and a dropped table would leave its views inactive); the views show the reloaded rows after their next refresh. The silver streams read bronze with `streaming-skip-delete-snapshots`, so the reset's delete is skipped.

- **Run it** between two loads: trigger `audit-uat-<project>_reset` (or `audit-main-...`) and enter `{"<project>_reset_tables": {"confirm": "uat"}}` in the trigger form's `task_args` field (`prod` for `audit-main`; as raw JSON configuration it is `{"task_args": {"<project>_reset_tables": {"confirm": "uat"}}}`). Any other value is refused before anything is deleted.
- **What is reloaded**: `starrocks` only the AuditLoader's 7 days, `polaris` and `lineage` 30 days, `airflow` everything (Airflow keeps its rows). Older rows are gone for good.

**`copy_task`**: every bronze row records the task that copied it: in Airflow `<dag_id>.<task_id>` (for example `audit-uat-lineage_audit.lineage_audit_brz_load`, from the platform's `LAKEHOUSE_JOB_NAME`), in Jupyter `jupyter.<notebook>`; rows loaded before 2026-12-02 say `bronze_ingestion`. The StarRocks, Polaris and lineage silver tables carry it on. The Airflow silver tables don't: there it would only name the `airflow_audit` loader, whose runs are already rows of the Airflow source, so the silver run dropped the column from existing tables (2026-12-04). Airflow bronze keeps it.

### Silver jobs: DataFrames only

Every silver job keeps its micro-batch a DataFrame: nothing is collected to the driver (`collect`, `toPandas`, `toLocalIterator`), no RDDs, no `createDataFrame` from local rows, and nothing counted (Spark's metrics and the tables' history hold row counts). Logic only Python expresses (StarRocks SQL masking, secret redaction, Airflow DAG parsing, SQL credential redaction for lineage) runs as Python UDFs in the plan (`notebooks/common/spark_frames.py`); Spark's Python workers import `notebooks` through `PYTHONPATH` in Airflow and `job_runtime.ship_package` in Jupyter. Micro-batches aren't cached: a cached batch hides its bronze table from OpenLineage's input list. `scripts/verify/spark-tests.sh` runs `tests/spark/` (the silver DataFrames on real Spark, equal to the Python rules) in the platform's Spark runtime image; CI and the local venv skip them (no PySpark).

## How-to

**Add a workflow**
1. Write the job in `notebooks/workload/<project>/<layer>/<job>.py`, in the layer folder that matches its role (see [entry points](#writing-an-entry-point)), and try it in Jupyter with `dev`. In a layer folder, the Initialization's `%run` path is `../../../common/jupyter_environment_resolver.py`.
2. Add `workflows/<project>/<name>.json` with `apiVersion`, `name` (unique in the repository), `schedule` and `tasks`.
3. Open a pull request into `uat`. `<product>_cd` validates and tests the branch.
4. Merge. Within about 5 minutes Airflow shows `<product>-uat-<name>`; run it there.
5. Open a pull request from `uat` into `main`. After the merge, `<product>-main-<name>` appears.

**Add a task with arguments and retries**: add an entry to `tasks` with `args`, `retries` and, optionally, `retry_delay_seconds`. Declare them in the entry point and read them with `parse_task_args(...)`.

**Add a Python package**:
1. Add `<package>==<version>` to `requirements.txt`, and check that the package has a Linux aarch64 wheel for CPython 3.10 (on PyPI, the file list of that version).
2. In Jupyter, run `lakehouse-install-requirements`, restart the kernel, and try your code with `dev`.
3. Open a pull request. CI refuses the change if the package conflicts with the platform's versions or has no suitable wheel.
4. If the package belongs in every product's environment, ask the platform team to add it to the platform's set instead.

**Run a dependency**: list the earlier task's name in `runs_after`. Tasks with no dependencies start in parallel after the config check.

**Check locally before pushing**:

```bash
python3 -m venv .venv && .venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m compileall -q dags notebooks
PATH=".venv/bin:$PATH" scripts/code_quality.sh all
.venv/bin/python -m pytest -q
```

The workflow validator runs in Jenkins. With a copy of the platform's `lakehouse_dags` package, you can also run it yourself: `PYTHONPATH=<platform>/infra/airflow python3 -m lakehouse_dags.validate .`

**Remove a workflow**: delete its JSON file. After the next bundle refresh the DAG disappears from Airflow, and its run history stays in Airflow's records.

## Security alerts

GitHub's Dependabot alerts (the repository's **Security** tab) cover the files that pin packages here:

- `requirements.txt`: this repository's extra packages for its workload code (none today);
- `requirements-dev.txt`: the test and code-quality tools (CI only, never deployed). `PyYAML`, `hypothesis` and `pytest` aren't pinned, so an alert for them may apply to a version CI no longer installs;
- the GitHub Actions entry GitHub lists for the repository.

They don't cover what the code runs on: pandas, numpy, pyarrow, PyYAML, PySpark and the rest of the platform's shared environment, and the Spark and Jupyter images. Those come from the lakehouse platform's lock and images, and their alerts (Dependabot and Trivy) are in the platform repository ([Vulnerability alerts](https://github.com/cdiogo1979/opensource-lakehouse-infra/blob/main/docs/reference/vulnerability-alerts.md)).

**Fixing one** is a normal change: branch, bump the pin in `requirements.txt` or `requirements-dev.txt`, open a pull request (CI checks `requirements.txt` against the platform lock, so a version that conflicts with a platform package fails before merge), then `uat` and `main`. If the fix needs a newer platform package, ask the platform team: it's a platform change, never an override here.

**Dismissing one** is fine when it doesn't apply: say why in the dismissal (for example "test tool, never deployed" or "vulnerable feature not used"). This repository has no Dependabot update pull requests; alerts only.

## Limits

- **No Python DAGs**: DAGs are declared only in JSON, and CI refuses Python files in `dags/` other than the stub. Until the platform enforces this in Airflow too, such files would still be parsed there, so keep `dags/` clean.
- **One container per run**: Spark runs in `local[*]` mode inside one container per DAG run, not on a distributed cluster.
- **Fixed environments**: Airflow runs only `prod` (from the production branch) and `uat` (from the UAT branch). `dev` is for Jupyter, and feature branches are tested in CI, not in Airflow.
- **Public repository only**: the platform reads it anonymously.
- **Scans, not webhooks**: Jenkins checks for changes every 5 or 30 minutes, and Airflow refreshes bundles about every 5 minutes. Pull requests from forks aren't built.
- **Packages from public PyPI, prebuilt aarch64 wheels only**: no private index, no source builds, and no cache: each Airflow run with a `requirements.txt` installs it again.
- **The platform's versions are fixed for a repository**: to change a locked package's version, the platform's lock has to change.
