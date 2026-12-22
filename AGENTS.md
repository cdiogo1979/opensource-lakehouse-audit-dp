# Project guide for agents

This is a lakehouse **data product repository**. [README.md](README.md) is the complete guide: how runs work, the workflow JSON reference, the entry-point and config contracts, Jupyter, CI, and limits. Read it before changing anything. This file lists only the rules agents must follow.

## What belongs here
- `workflows/<project>/<name>.json`: Airflow DAG declarations (workflow JSON v1, see the README), grouped by subproject. This is the only way to declare DAGs.
- `notebooks/workload/<project>/` (and its layer folders `bronze/`, `silver/`, `gold/`, `ops/`, `deploy/`, `other/`): the subproject's Spark entry points in Jupytext `py:percent` format, runnable by `spark-submit` and as notebooks.
- `notebooks/common/`: shared helpers (`config_loader.py`, `cli.py`, `job_runtime.py`), used by Airflow runs and Jupyter, and the Jupyter `%run` script `jupyter_environment_resolver.py`.
- `materialized_views/<project>/<name>.sql`: StarRocks materialized views, one `CREATE MATERIALIZED VIEW ${mv_database}.<name>` statement per file, deployed by the platform to UAT and prod as the product writer.
- `configs/<env>.yml` and optional `configs/<product>/<env>.yml`: non-secret settings for `prod`, `uat`, `dev`.
- `dags/lakehouse.py`: the platform stub. **Never edit it, and never add files to `dags/`.**
- `requirements.txt`: optional extra Python packages for the workload code, installed by the platform at each Airflow run and with `lakehouse-install-requirements` in Jupyter.
- `tests/`, `scripts/code_quality.sh`, `Jenkinsfile`, `requirements-dev.txt`.
- `aidlc-docs/current/`: the active AI-DLC intent's documents, stage artifacts, `aidlc-state.md` and `audit.md`, until the intent closes.
- `aidlc-docs/knowledge/`: canonical, current facts that carry across intents:
  - `aidlc-docs/knowledge/<project>/application-design.md`: the subproject's architecture;
  - `aidlc-docs/knowledge/<project>/functional-design/<component>.md`: one consolidated functional design per component (business logic, rules, domain entities).
- `aidlc-docs/archive/<intent-id>/`: immutable snapshots and summaries of closed intents. Never edit archived history.

## Subproject layout
Every subproject has a folder with the **same name** under `workflows/` and `notebooks/workload/` (and `materialized_views/` and, for AI-DLC work, `aidlc-docs/knowledge/`). This repository is the **`audit` data product**: one subproject per audited source. Its subprojects are `starrocks` (StarRocks query audit, intent `20261125-starrocks-query-audit`) and `polaris` (Polaris catalog audit, intent `20261126-polaris-catalog-audit`: `polaris_audit.json`, `polaris_deploy.json`, `bronze/bronze_ingestion.py`, `silver/silver_processing.py`, `deploy/deploy_bronze_tables.py`, `notebooks/common/polaris_audit.py`, four `mv_polaris_*` views) and `airflow` (Airflow job audit, intent `20261130-airflow-job-audit`: `airflow_audit.json`, `airflow_deploy.json`, the same three notebooks, `notebooks/common/airflow_audit.py`, four `mv_airflow_*` views; its checkpoints are per source, `<checkpoint_path>/airflow/<source>`, because two streams feed `airflow_task_attempt`) and `lineage` (Spark lineage, intent `20261202-spark-lineage-audit`: `lineage_audit.json`, `lineage_deploy.json`, the same three notebooks, `notebooks/common/lineage_audit.py`, three `mv_lineage_*` views and two gold Iceberg tables (`gold/gold_processing.py`: `lineage_table_latest`, `lineage_column_latest`, updated incrementally); bronze is a file stream on the platform's lineage bucket, and its silver checkpoints are per silver table, `<checkpoint_path>/lineage/<silver table>`, because three streams read one bronze table). `starrocks` uses:

```text
workflows/
└── starrocks/
    ├── starrocks_audit.json         twice-a-day bronze pull, then silver load
    └── starrocks_deploy.json        manual: creates the bronze table
notebooks/
├── common/                 shared by every subproject (audit_sql.py: SQL masking and classification)
└── workload/
    └── starrocks/
        ├── bronze/                  raw ingestion
        │   └── bronze_ingestion.py
        ├── silver/                  cleaned or conformed data
        │   └── silver_processing.py
        ├── gold/                    curated, consumption-ready data
        ├── ops/                     operational notebooks run as needed
        │   └── ops_generate_sample_events.py
        ├── deploy/                  deployment of assets the pipelines don't create
        │   └── deploy_bronze_table.py
        └── other/                   notebooks that fit no medallion layer
materialized_views/
└── starrocks/
    └── mv_starrocks_user_day.sql   (and the other gold views)
aidlc-docs/knowledge/
└── starrocks/
    ├── application-design.md
    └── functional-design/
```

- **Layers** (notebooks only; workflows are grouped by subproject only): put each new notebook in the layer folder that matches its role:
  - `bronze/` for raw ingestion, `silver/` for cleaned or conformed data, `gold/` for curated, consumption-ready data;
  - `ops/` for operational notebooks run as needed (data migrations, data patching, other maintenance), not part of the medallion pipeline; describe prerequisites and execution considerations in the title cell;
  - `deploy/` for notebooks that deploy or update assets the pipelines don't create (for example views); describe the target assets and deployment assumptions in the title cell;
  - `other/` for notebooks that fit none of the above (for example a one-off smoke test).

  These six are the only folders, one level deep. The platform also accepts a notebook directly in the subproject folder, but put each notebook in the folder that matches its role.
- **Entry points**: a workflow in `workflows/<project>/` names a notebook of `notebooks/workload/<project>/` in its `entrypoint`: for example `silver/silver_processing.py` or `deploy/deploy_bronze_table.py` (a file directly in the folder is named without a folder). The platform runs `notebooks/workload/<project>/<entrypoint>` and refuses other folders.
- **Names**: DAG IDs are `<bundle>-<name>`, without the subproject, so a workflow name must be unique across all subprojects of this repository; CI refuses a repeated name.
- **New subproject**: create both folders together, with lowercase letters, digits, `_` or `-` in the name; nothing goes directly into `workflows/` or `notebooks/workload/` (a test checks it). Shared code stays in `notebooks/common/`; configuration in `configs/`.
- **Naming conventions** (as `starrocks` applies them; each notebook defines its own names from the config):
  - **notebooks**: `<layer>_<action>.py` in the layer folder (`bronze_ingestion.py`, `silver_processing.py`);
  - **bronze tables**: `<project>_<entity>_<source>_brz` (`starrocks_audit_event_fe_brz`, source `fe`, the StarRocks frontend); **silver tables**: `<project>_<entity>` (`starrocks_audit_event`). All tables live in the environment's one namespace (`database_name`), so the layer is part of the name;
  - **table locations**: `<storage_path>/<catalog_name>/<database_name>/<table>`, set when the table is created;
  - **workflows**: `<project>_<purpose>` (`starrocks_audit`); **tasks**: `<target_table>_load` (`starrocks_audit_event_load`);
  - **checkpoints**: `<checkpoint_path>/<project>/<target_table>` (`.../checkpoints/starrocks/starrocks_audit_event`);
  - **materialized views**: `mv_<project>_<purpose>` (`mv_starrocks_slow_failed`), or named for the dimensions an aggregate keeps (`mv_starrocks_user_day`).
- **Expected artifacts** when adding or changing a workload, updated together: the notebook in `notebooks/workload/<project>/`, its workflow in `workflows/<project>/` when it is scheduled or orchestrated, environment values in `configs/`, and its tests. Use names that make clear which notebook and settings a workflow uses.
- **Durable design knowledge** (AI-DLC): one application design per subproject and one consolidated functional design per component under `aidlc-docs/knowledge/<project>/`; drafts and approvals stay in `aidlc-docs/current/` and are promoted at intent closure, with the originals archived.

## Rules
- **No DAG code**: don't write Airflow DAG code, operators, or a DAG factory here. The lakehouse platform's `lakehouse_dags` package builds the DAGs from `workflows/*.json`. DAG IDs are `<bundle>-<name>` and must not be set or changed in this repository.
- **Valid workflows**: keep every workflow file valid. One invalid file blocks all of the bundle's DAGs in Airflow. CI runs `lakehouse-validate-workflows .`. Unknown fields are refused, `name` must equal the file name and be unique in the repository, and `entrypoint` must exist in `notebooks/workload/<project>/`.
- **Entry points**:
  - use `notebooks.common.job_runtime.start_spark_job(app_name)` for the config and the Spark session, and declare task arguments for `notebooks.common.cli.parse_task_args(...)` (workflow `args` after `--` in Airflow, the notebook's `TASK_ARGS_VALUES` dict in Jupyter; values are strings, never templated; check them in the job);
  - never configure Spark catalogs, tokens or redaction here: the platform's `lakehouse_spark` does that;
  - structure every notebook in `notebooks/workload/<project>/` as: title, `## Initialization`, `## Imports`, the job's own sections, `## Execution` (only the `__main__` block); a test checks it;
  - start every notebook in `notebooks/workload/<project>/` with the Initialization section (after the title cell): `# !lakehouse-install-requirements ~/work/opensource-lakehouse-audit-dp` and `# %run ../../../common/jupyter_environment_resolver.py` (from a layer folder; `../../common/...` for a notebook directly in the subproject folder); the resolver defines `spark` and `config` in Jupyter;
  - a notebook with task arguments has a `## Task arguments` section after `## Imports`: `TASK_ARGS_DEFINITION` (for `parse_task_args`), then `TASK_ARGS_VALUES`, a dict of argument names to string values with a working example, read only in Jupyter (no input widgets); the Execution block parses and checks the arguments (`check_arguments`), prints `<notebook>.py: <message>` and exits 2 on a bad value in Airflow, and raises in Jupyter;
  - keep run code under `if __name__ == "__main__":` and stop Spark in `finally:`.
- **Materialized views**:
  - develop and test a view by hand in the dev MV database first, then declare it in `materialized_views/<project>/<name>.sql`; never create views in UAT or prod by hand;
  - one statement per file: `CREATE MATERIALIZED VIEW ${mv_database}.<file name>`, a `COMMENT` describing it, a `REFRESH` clause, and `${catalog}.${namespace}.<table>` for every source table; no other placeholder or statement; read silver (or gold) tables, never bronze;
  - don't write the `lakehouse-mv` marker yourself: the platform adds it; removing a file drops the deployed view;
  - add a test for the view's intent (as `tests/starrocks/test_materialized_views.py` does).
- **Tests of notebooks with the same file name in several subprojects** (`bronze_ingestion.py`): load them by path under a unique module name (`tests/polaris/conftest.py` `load_notebook`; `tests/airflow/airflow_testing.py` for `airflow` and `tests/lineage/lineage_testing.py` for `lineage`, uniquely named modules because `from conftest import` resolves to whichever subproject's `conftest` loaded first), not from `sys.path`.
- **Security alerts** (Dependabot):
  - a dependency fix is a normal change: branch, pull request (CI), `uat`, then `main`; bump only `requirements.txt` or `requirements-dev.txt`;
  - never pin, override or add a platform package (pandas, pyarrow, PySpark, ...) here to fix an alert: that is a change to the platform's lock, in the platform repository;
  - dismiss an alert only with a reason in its comment.
- **Configs**:
  - the loader accepts only `dev`, `uat` and `prod`, requires `storage_path` and `database_name`, and never falls back across environments;
  - values must be the product's own namespaces and buckets;
  - `checkpoint_path` (for Spark Structured Streaming) is `s3ckpt://<bucket>/checkpoints` in the environment's own bucket; the platform mounts the key for it. Never use `s3://` or `s3a://` for a checkpoint, and give each stream its own subpath;
  - no credentials, tokens, or endpoints anywhere in the repository.
- **Dependencies**:
  - Airflow, Spark, PySpark and Python versions belong to the platform; don't pin or install them here.
  - Entry points run on the platform's Python 3.10 set (PyYAML, requests, pandas, numpy, pyarrow, ...) plus `requirements.txt`.
  - `requirements.txt` holds only plain, pinned requirements (`name==version`): no pip options, URLs, paths, or `pyspark`/`py4j`/`pip`/`setuptools`/`wheel`. Every package must have a CPython 3.10 Linux aarch64 wheel for glibc 2.31 or older, and must not need a different version of a platform package. CI (`lakehouse-validate-workflows .`) checks this.
  - Test tools go in `requirements-dev.txt`.
- **Spark jobs stay DataFrames**: never collect a DataFrame to the driver (`collect`, `toPandas`, `toLocalIterator`) to rebuild it with `createDataFrame`, never use RDDs, and never count rows in a load (Spark metrics and table history hold them); express logic with Spark SQL functions and, only where Python is needed, Python UDFs from `notebooks/common` (`spark_frames.py`). Test DataFrame code in `tests/spark/` (`scripts/verify/spark-tests.sh`).
- **Python style**: Google-style docstrings on new functions, Black and Ruff with line length 200, Flake8 and Bandit clean (`scripts/code_quality.sh all`).
- **Keep the docs current**: update `README.md`, and this file if a rule changes, whenever the layout or a contract changes. Whenever a notebook changes, revise its title cell so it describes the notebook's current purpose, inputs and effects.
- **AI-DLC work**: follow `.agents/skills/aidlc-workflows/SKILL.md`; artifacts live in `aidlc-docs/`.
