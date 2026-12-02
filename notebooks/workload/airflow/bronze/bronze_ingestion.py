# %% [markdown]
# # Airflow audit: bronze ingestion
#
# This Jupytext `py:percent` notebook pulls Airflow's DAG runs, task instances, earlier task
# tries and audit log into the four bronze tables of the environment's namespace. The
# platform exposes them, read-only, from Airflow's metadata database through the StarRocks
# catalog `airflow_audit` (config `airflow_audit_source`, default
# `airflow_audit.audit_export`) as the views `airflow_dag_runs`, `airflow_task_instances`,
# `airflow_task_instance_history` and `airflow_log`. Every environment (prod, uat and dev)
# pulls the same real stream (every product's DAGs) into its own bronze tables.
#
# For each source in turn, the run reads the newest `event_time` already in that bronze
# table (the watermark) and selects the view's rows whose change time is at or after
# `lookback_minutes` before it (default 30): `updated_at_ms` for runs and tries, which moves
# on every state change, so a run is pulled again each time it changes; `dttm_ms` for the
# audit log. The first run takes everything the view holds. Rows are read in chunks of 20000
# and appended as `<id>`, `event_time` (UTC, from the change time), `payload` (the view row as
# canonical JSON), `copied_at` and `copy_task` (the Airflow task `<dag_id>.<task_id>`, or `jupyter.bronze_ingestion`). A row without an id or
# time is skipped and counted. Bronze keeps every version pulled; silver keeps the latest. If
# one source fails, the others still run, and the run then fails. Logs one JSON record per
# source and a summary.
#
# **Connection**: the platform's `lakehouse_starrocks.connect()`. In Airflow it logs in as
# the product writer with the run's token; in Jupyter it logs in as you and asks for your
# StarRocks (LDAP) password, which is never stored. Your account (or the writer) needs the
# product file's `platform_sources.airflow_audit: read` (owners, developers, writer).
#
# **Prerequisites**: the bronze tables exist (`deploy/deploy_bronze_tables.py`, workflow
# `airflow_deploy`). In Airflow, `workflows/airflow/airflow_audit.json` runs it hourly (task
# `airflow_audit_brz_load`) before the silver task. In Jupyter, run the Initialization
# cells, set `lookback_minutes` in `TASK_ARGS_VALUES` if needed, and run the remaining cells.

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
# Standard imports and logging, and the shared Airflow audit logic.

# %%
import json
import logging
import re
import sys
from datetime import datetime, timedelta, timezone

from notebooks.common.audit_sql import chunked, ddl_columns, utc_naive
from notebooks.common.job_runtime import copy_task
from notebooks.common.airflow_audit import SOURCES, bronze_columns, source_to_bronze, source_view, utc_to_ms

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Task arguments
#
# The definition (which arguments the job accepts, in Airflow and Jupyter) and this
# run's values in Jupyter. Airflow uses the workflow's `args` (none: the default).

# %%
# The arguments this job accepts: how far before each bronze watermark to read again, in minutes.
TASK_ARGS_DEFINITION = {"lookback_minutes": {"default": "30"}}

# Jupyter only: this run's values, as strings (a name left out takes its default).
TASK_ARGS_VALUES = {"lookback_minutes": "30"}

MAX_LOOKBACK_MINUTES = 43_200  # 30 days
MINUTES = re.compile(r"0|[1-9][0-9]{0,4}")


def check_arguments(arguments: dict) -> int:
    """The lookback in minutes, from ``"0"`` to ``"43200"`` written in digits.

    Raises:
        ValueError: Any other value.
    """
    value = arguments.get("lookback_minutes")
    if not isinstance(value, str) or not MINUTES.fullmatch(value) or int(value) > MAX_LOOKBACK_MINUTES:
        raise ValueError(f"lookback_minutes must be a whole number of minutes from 0 to {MAX_LOOKBACK_MINUTES}, not {value!r}")
    return int(value)


# %% [markdown]
# ## Names
#
# The bronze tables and the views come from the shared module and the config.

# %%
LOADER = "bronze_ingestion"
CHUNK_SIZE = 20_000


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>``."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


# %% [markdown]
# ## Pull
#
# The watermark comes from bronze through Spark; the rows come from StarRocks through the
# platform's connection. The query's only parameter is the start time in epoch milliseconds.


# %%
def bronze_watermark(spark, config, source):
    """The newest ``event_time`` in the source's bronze table, or ``None`` when it is empty.

    Raises:
        RuntimeError: The bronze table doesn't exist yet.
    """
    table = qualified_table(config, source.bronze_table)
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"bronze table {table} not found: run the airflow_deploy workflow first")
    row = spark.sql(f"SELECT max(event_time) AS watermark FROM {table}").collect()[0]  # nosec B608 - table name from config, checked by Polaris
    return utc_naive(row["watermark"])


def pull_query(view: str, ms_column: str, since_ms) -> tuple:
    """The view query and its parameters: rows changed from ``since_ms`` (all rows when ``None``), oldest first."""
    if since_ms is None:
        return f"SELECT * FROM {view} ORDER BY {ms_column}", ()  # nosec B608 - view checked by source_view, column a constant
    return f"SELECT * FROM {view} WHERE {ms_column} >= %s ORDER BY {ms_column}", (int(since_ms),)  # nosec B608 - as above


def fetch_rows(connection, sql: str, parameters: tuple, size: int = CHUNK_SIZE):
    """The query's rows as dicts of column name to value, read ``size`` at a time."""
    cursor = connection.cursor()
    try:
        cursor.execute(sql, parameters)
        names = [column[0] for column in cursor.description]
        while True:
            batch = cursor.fetchmany(size)
            if not batch:
                return
            for values in batch:
                yield dict(zip(names, values))
    finally:
        cursor.close()


def append_rows(spark, config, source, rows: list) -> None:
    """Append bronze tuples to the source's bronze table."""
    spark.createDataFrame(rows, ddl_columns(bronze_columns(source))).writeTo(qualified_table(config, source.bronze_table)).append()


def open_connection():
    """A StarRocks connection from the platform: the product writer in Airflow, yourself in Jupyter."""
    from lakehouse_starrocks import connect

    return connect()


def ingest_source(spark, config, connection, source, lookback_minutes: int, now: datetime, size: int = CHUNK_SIZE) -> dict:
    """Pull one source's rows from its watermark minus the lookback into bronze; returns its counts."""
    watermark = bronze_watermark(spark, config, source)
    since = None if watermark is None else watermark - timedelta(minutes=lookback_minutes)
    view = source_view(config, source)
    sql, parameters = pull_query(view, source.ms_column, None if since is None else utc_to_ms(since))
    counts = {"source": source.name, "view": view, "table": qualified_table(config, source.bronze_table), "rows": 0, "skipped": 0, "chunks": 0, "first_event": None, "last_event": None}
    task = copy_task(LOADER)
    for chunk in chunked(fetch_rows(connection, sql, parameters, size), size):
        converted = [source_to_bronze(row, source, now, task) for row in chunk]
        rows = [row for row in converted if row is not None]
        counts["skipped"] += len(converted) - len(rows)
        if not rows:
            continue
        append_rows(spark, config, source, rows)
        counts["rows"] += len(rows)
        counts["chunks"] += 1
        counts["first_event"] = counts["first_event"] or rows[0][1].isoformat()
        counts["last_event"] = rows[-1][1].isoformat()
    counts.update({"watermark": watermark.isoformat() if watermark else None, "since": since.isoformat() if since else None})
    return counts


def process(spark, config, lookback_minutes: int, connect=open_connection) -> dict:
    """Ingest every source in order on one connection, log, and fail at the end if any source failed."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    target = {"layer": "bronze", "environment": getattr(config, "environment", None), "lookback_minutes": lookback_minutes}
    logger.info("Bronze ingestion start: %s", json.dumps(target, sort_keys=True))
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    results, failed = [], []
    connection = connect()
    try:
        for source in SOURCES:
            try:
                counts = ingest_source(spark, config, connection, source, lookback_minutes, now)
            except Exception as error:  # noqa: BLE001 - one source's failure must not stop the others (PR-4)
                logger.error("Bronze ingestion of %s failed: %s", source.name, type(error).__name__)
                failed.append(source.name)
                results.append({"source": source.name, "failed": True, "error": type(error).__name__})
                continue
            logger.info("Bronze ingestion of %s: %s", source.name, json.dumps(counts, sort_keys=True))
            results.append(counts)
    finally:
        connection.close()
    record = {**target, "sources": results, "failed": failed}
    logger.info("Bronze ingestion summary: %s", json.dumps(record, sort_keys=True))
    if failed:
        raise RuntimeError("bronze ingestion failed for: " + ", ".join(failed))
    return record


# %% [markdown]
# ## Execution
#
# Reads and checks the task arguments (the workflow's `args` in Airflow,
# `TASK_ARGS_VALUES` in Jupyter). In Airflow, `start_spark_job` loads the environment's
# config and starts Spark; in Jupyter, the Initialization already defined `spark` and
# `config`. Spark is stopped at the end, also after a failure.

# %%
if __name__ == "__main__":
    # Importing this notebook from pytest must not start Spark or parse arguments.
    from notebooks.common.cli import parse_task_args

    try:
        lookback_minutes = check_arguments(parse_task_args(TASK_ARGS_DEFINITION, prog="bronze_ingestion.py"))
    except ValueError as error:
        if "ipykernel" in sys.modules:
            raise
        print(f"bronze_ingestion.py: {error}", file=sys.stderr)
        raise SystemExit(2) from None
    if "ipykernel" not in sys.modules:
        from notebooks.common.job_runtime import start_spark_job

        spark, config = start_spark_job("bronze_ingestion")
    try:
        process(spark, config, lookback_minutes)
    finally:
        spark.stop()
