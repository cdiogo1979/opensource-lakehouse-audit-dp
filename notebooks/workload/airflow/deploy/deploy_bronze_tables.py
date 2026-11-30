# %% [markdown]
# # Airflow audit: deploy the bronze tables
#
# This Jupytext `py:percent` notebook creates the four bronze tables of the Airflow
# audit in the environment's namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`:
#
# - `airflow_dag_run_db_brz` (key `id`): Airflow's DAG runs, one row per version pulled;
# - `airflow_task_instance_db_brz` (key `id`): the task instances (current tries);
# - `airflow_task_history_db_brz` (key `task_instance_id`): the earlier tries;
# - `airflow_log_db_brz` (key `id`): Airflow's audit log.
#
# `bronze/bronze_ingestion.py` appends to them every hour with the columns `<id>`,
# `event_time` (UTC), `payload` (the platform's view row as JSON), `copied_at` and
# `copy_task`. They are Iceberg tables, format-version 2, written as Parquet,
# partitioned by day of `event_time`, and append-only; nothing deletes their rows.
#
# Safe to re-run: an existing table with the expected columns is left alone; one with
# other columns stops the run (it is never altered). Logs one JSON record per table.
#
# **Run it** once per environment before the first bronze run: in Airflow with the
# manual workflow `airflow_deploy` (task `airflow_audit_brz_create`, as the product
# writer) for uat and prod; in Jupyter for dev. No task arguments.

# %% [markdown]
# ## Initialization
#
# Jupyter only: in `spark-submit` (Airflow) these two cells are comments.
# 1. Install this repository's extra packages (`requirements.txt`). After the
#    first install in a server session, restart the kernel, then run all cells.
# 2. Find this clone, load its config and start Spark: `dev` by default; for
#    another environment, run `%env LAKEHOUSE_ENVIRONMENT=uat` (or `prod`) first.
#    It defines `spark` and `config`.

# %%
# !lakehouse-install-requirements ~/work/opensource-lakehouse-audit-dp

# %%
# %run ../../../common/jupyter_environment_resolver.py

# %% [markdown]
# ## Imports
#
# Standard imports and logging, and the bronze contracts from the shared Airflow audit module.

# %%
import json
import logging

from notebooks.common.audit_sql import ddl_columns
from notebooks.common.airflow_audit import SOURCES, bronze_columns

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# The bronze tables follow `<project>_<entity>_<source>_brz`: project `airflow`, entities
# `dag_run`, `task_instance`, `task_history`, `log`, source `db` (Airflow's metadata database).


# %%
def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


# %% [markdown]
# ## Bronze tables
#
# The DDL and the schema check. Spark reports types in lower case (`string`,
# `timestamp`), the contract writes them in upper case.


# %%
def create_table_sql(config, source) -> str:
    """The ``CREATE TABLE`` statement of a source's bronze contract for this environment."""
    table = source.bronze_table
    return (
        f"CREATE TABLE {qualified_table(config, table)} ({ddl_columns(bronze_columns(source))}) USING iceberg "
        f"PARTITIONED BY (days(event_time)) LOCATION '{table_location(config, table)}' "
        "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')"
    )


def schema_problems(expected_columns, actual: list) -> list:
    """Differences between an existing table's ``(name, type)`` columns and the contract."""
    expected = [(name, kind.lower()) for name, kind in expected_columns]
    found = [(str(name).lower(), str(kind).lower()) for name, kind in actual]
    if found == expected:
        return []
    problems = [f"missing column {name} {kind}" for name, kind in expected if (name, kind) not in found]
    problems += [f"unexpected column {name} {kind}" for name, kind in found if (name, kind) not in expected]
    return problems or ["the columns are in a different order than the contract"]


def ensure_bronze_table(spark, config, source) -> str:
    """Create a source's bronze table if it is missing; check it otherwise.

    Returns:
        ``created`` or ``exists``.

    Raises:
        ValueError: The existing table's columns differ from the contract (it is not altered).
    """
    table = qualified_table(config, source.bronze_table)
    if spark.catalog.tableExists(table):
        problems = schema_problems(bronze_columns(source), [(field.name, field.dataType.simpleString()) for field in spark.table(table).schema.fields])
        if problems:
            raise ValueError(f"{table} does not match the bronze contract: " + "; ".join(problems))
        return "exists"
    spark.sql(create_table_sql(config, source))
    return "created"


def deploy(spark, config) -> list:
    """Ensure every bronze table and log what was done; returns the logged records."""
    records = []
    for source in SOURCES:
        record = {
            "layer": "bronze",
            "environment": getattr(config, "environment", None),
            "table": qualified_table(config, source.bronze_table),
            "location": table_location(config, source.bronze_table),
            "result": ensure_bronze_table(spark, config, source),
        }
        logger.info("Bronze table deploy: %s", json.dumps(record, sort_keys=True))
        records.append(record)
    return records


# %% [markdown]
# ## Execution
#
# In Airflow, `start_spark_job` loads the environment's config and starts Spark; in
# Jupyter, the Initialization already defined `spark` and `config`. Spark is stopped
# at the end, also after a failure.

# %%
if __name__ == "__main__":
    # Importing this notebook from pytest must not start Spark.
    import sys

    if "ipykernel" not in sys.modules:
        from notebooks.common.job_runtime import start_spark_job

        spark, config = start_spark_job("deploy_bronze_tables")
    try:
        deploy(spark, config)
    finally:
        spark.stop()
