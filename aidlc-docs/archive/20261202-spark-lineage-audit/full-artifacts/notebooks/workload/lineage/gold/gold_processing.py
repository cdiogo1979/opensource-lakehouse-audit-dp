# %% [markdown]
# # Spark lineage audit: gold processing
#
# This Jupytext `py:percent` notebook keeps two gold Iceberg tables with the **latest** lineage,
# in the environment's namespace:
#
# - `lineage_table_latest`: one row per table Spark wrote data to, with its latest write (time,
#   data product and environment of the writing session, run, job, Airflow DAG and task, state,
#   Iceberg snapshot, rows, files, bytes, columns), the input tables of that write, the number of
#   writes and the first write seen;
# - `lineage_column_latest`: one row per column of each such table (its columns at the latest
#   write), with the input columns and transformations of the latest run that reported lineage
#   for that column (none when no run did).
#
# An input that is also the write's target (the target of a `foreachBatch` `MERGE`, marked
# `self_reference` in silver) is never an input here.
#
# **Incremental**: each gold table remembers the silver `loaded_at` it has caught up to
# (`source_loaded_at`). A run takes the tables whose silver runs, datasets or columns were
# merged since then, recomputes only their rows from silver with Spark SQL, and merges them:
# changed rows are updated, new ones inserted, and columns a recomputed table no longer has
# are deleted (all in Spark SQL; nothing is counted or collected). The first run (or a run
# after a reset) computes every table.
#
# Requires the silver tables (`silver/silver_processing.py`). In Airflow,
# `workflows/lineage/lineage_audit.json` runs it every hour after the silver task (task
# `lineage_latest_load`). No task arguments. Logs one JSON record per table.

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
# Standard imports and logging, and the table contracts of the shared lineage audit module.

# %%
import json
import logging
from datetime import datetime
from typing import Optional

from notebooks.common.audit_sql import ddl_columns
from notebooks.common.lineage_audit import (
    COLUMN_LATEST,
    COLUMN_TABLE,
    DATASET_TABLE,
    GOLD_COLUMNS,
    GOLD_KEY_COLUMNS,
    GOLD_TABLES,
    RUN_TABLE,
    TABLE_LATEST,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# Every table lives in the environment's one namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`.


# %%
def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


def sql_text(value: str) -> str:
    """A Spark SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def sql_time(value: datetime) -> str:
    """A Spark SQL timestamp literal (UTC session)."""
    return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def create_table_sql(config, table: str) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a gold table (small: not partitioned)."""
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified_table(config, table)} ({ddl_columns(GOLD_COLUMNS[table])}) USING iceberg "
        f"LOCATION '{table_location(config, table)}' TBLPROPERTIES ('format-version'='2')"
    )


# %% [markdown]
# ## Changed tables
#
# The tables whose silver rows were merged after the gold table's watermark and up to this
# run's high-water mark (the latest silver `loaded_at` when the run started).


# %%
def window(column: str, since: Optional[datetime], until: datetime) -> str:
    """``column`` in ``(since, until]``; no lower bound on the first run."""
    lower = "" if since is None else f"{column} > {sql_time(since)} AND "
    return f"{lower}{column} <= {sql_time(until)}"


def changed_tables_sql(config, since: Optional[datetime], until: datetime) -> str:
    """``catalog, namespace, table_name`` of every written table with silver changes in the window."""
    datasets, runs, columns = (qualified_table(config, t) for t in (DATASET_TABLE, RUN_TABLE, COLUMN_TABLE))
    return (
        "SELECT DISTINCT catalog, namespace, table_name FROM ("  # nosec B608 - names from config and module constants; values are escaped literals
        f"SELECT catalog, namespace, table_name FROM {datasets} WHERE direction = 'output' AND table_name IS NOT NULL AND {window('loaded_at', since, until)} "
        f"UNION ALL SELECT d.catalog, d.namespace, d.table_name FROM {datasets} d JOIN {runs} r ON r.run_id = d.run_id "
        f"WHERE d.direction = 'output' AND d.table_name IS NOT NULL AND {window('r.loaded_at', since, until)} "
        f"UNION ALL SELECT output_catalog, output_table_namespace, output_table FROM {columns} WHERE output_table IS NOT NULL AND {window('loaded_at', since, until)}"
        ")"
    )


# %% [markdown]
# ## Latest lineage
#
# A write is an output with the row count Spark reports when it writes data (`append_data`,
# `replace_data`, ...); a stream reading a table (`scan_existing_rdd`, reported with the table as
# input and output) and `create_table` report none, so they are not writes. The latest write of a
# table is its write with the newest event time (then run ID).
# Both queries read only the changed tables (the temporary view `lineage_changed_tables`).

# %%
LATEST_WRITES = """
    SELECT
        d.catalog, d.namespace, d.table_name, d.product, d.environment, d.run_id, d.job_name, d.event_time,
        d.snapshot_id, d.row_count, d.file_count, d.size_bytes, d.field_names,
        r.root_dag_id, r.root_task_id, r.state,
        row_number() OVER (PARTITION BY d.catalog, d.namespace, d.table_name ORDER BY d.event_time DESC NULLS LAST, d.run_id DESC) AS recency,
        count(*) OVER (PARTITION BY d.catalog, d.namespace, d.table_name) AS writes,
        min(d.event_time) OVER (PARTITION BY d.catalog, d.namespace, d.table_name) AS first_written_at
    FROM {datasets} d
    JOIN lineage_changed_tables c ON c.catalog = d.catalog AND c.namespace = d.namespace AND c.table_name = d.table_name
    LEFT JOIN {runs} r ON r.run_id = d.run_id
    WHERE d.direction = 'output' AND d.row_count IS NOT NULL
"""


def table_latest_sql(config, until: datetime) -> str:
    """One row per changed table: its latest write and that write's input tables."""
    datasets, runs = qualified_table(config, DATASET_TABLE), qualified_table(config, RUN_TABLE)
    writes = LATEST_WRITES.format(datasets=datasets, runs=runs)
    name = "concat_ws('.', i.catalog, i.namespace, i.table_name)"
    return f"""
SELECT
    l.catalog, l.namespace, l.table_name, l.product, l.environment,
    l.event_time AS last_written_at, l.run_id AS last_run_id, l.job_name AS last_job_name,
    l.root_dag_id AS last_dag_id, l.root_task_id AS last_task_id, l.state AS last_state,
    l.snapshot_id AS last_snapshot_id, l.row_count AS last_row_count, l.file_count AS last_file_count, l.size_bytes AS last_size_bytes,
    l.field_names AS columns, CAST(l.writes AS BIGINT) AS writes, l.first_written_at,
    CAST(count(DISTINCT i.dataset_name) AS BIGINT) AS input_table_count,
    nullif(concat_ws(', ', array_sort(collect_set({name}))), '') AS input_tables,
    {sql_time(until)} AS source_loaded_at, current_timestamp() AS loaded_at
FROM ({writes}) l
LEFT JOIN {datasets} i ON i.run_id = l.run_id AND i.direction = 'input' AND NOT i.self_reference AND i.table_name IS NOT NULL
WHERE l.recency = 1
GROUP BY l.catalog, l.namespace, l.table_name, l.product, l.environment, l.event_time, l.run_id, l.job_name, l.root_dag_id, l.root_task_id, l.state,
    l.snapshot_id, l.row_count, l.file_count, l.size_bytes, l.field_names, l.writes, l.first_written_at
"""  # nosec B608 - names from config and module constants; values are escaped literals


def column_latest_sql(config, until: datetime) -> str:
    """One row per column of each changed table's latest write, with the latest run's column lineage."""
    datasets, runs, columns = (qualified_table(config, t) for t in (DATASET_TABLE, RUN_TABLE, COLUMN_TABLE))
    writes = LATEST_WRITES.format(datasets=datasets, runs=runs)
    input_column = "concat_ws('.', x.input_catalog, x.input_table_namespace, x.input_table, x.input_field)"
    return f"""
SELECT
    t.catalog, t.namespace, t.table_name, t.column_name, t.product, t.environment,
    t.event_time AS table_last_written_at,
    e.input_column_count, e.input_columns, e.transformations, e.lineage_run_id, e.lineage_job_name, e.lineage_seen_at,
    {sql_time(until)} AS source_loaded_at, current_timestamp() AS loaded_at
FROM (
    SELECT w.*, f.column_name FROM ({writes}) w
    LATERAL VIEW explode(split(w.field_names, ',')) f AS column_name
    WHERE w.recency = 1 AND w.field_names IS NOT NULL
) t
LEFT JOIN (
    SELECT
        x.output_catalog, x.output_table_namespace, x.output_table, x.output_field,
        CAST(count(DISTINCT {input_column}) AS BIGINT) AS input_column_count,
        concat_ws(', ', array_sort(collect_set({input_column}))) AS input_columns,
        concat_ws(', ', array_sort(collect_set(trim(concat_ws(' ', x.transformation_type, x.transformation_subtype))))) AS transformations,
        max(x.run_id) AS lineage_run_id, max(x.job_name) AS lineage_job_name, max(x.seen_at) AS lineage_seen_at
    FROM (
        SELECT col.*, r.state_time AS seen_at,
            dense_rank() OVER (
                PARTITION BY col.output_catalog, col.output_table_namespace, col.output_table, col.output_field
                ORDER BY r.state_time DESC NULLS LAST, col.run_id DESC
            ) AS recency
        FROM {columns} col
        JOIN lineage_changed_tables c ON c.catalog = col.output_catalog AND c.namespace = col.output_table_namespace AND c.table_name = col.output_table
        JOIN {runs} r ON r.run_id = col.run_id
        WHERE NOT col.self_reference AND col.input_table IS NOT NULL
    ) x
    WHERE x.recency = 1
    GROUP BY x.output_catalog, x.output_table_namespace, x.output_table, x.output_field
) e ON e.output_catalog = t.catalog AND e.output_table_namespace = t.namespace AND e.output_table = t.table_name AND e.output_field = t.column_name
WHERE t.column_name <> ''
"""  # nosec B608 - names from config and module constants; values are escaped literals


def source_sql(config, table: str, view: str) -> str:
    """The MERGE source: the recomputed rows, plus delete markers for the gold rows of recomputed
    tables that the recomputation no longer has (columns a table dropped). All in SQL: nothing
    is collected to the driver."""
    if table != COLUMN_LATEST:
        return f"SELECT *, false AS _gone FROM {view}"  # nosec B608 - names from module constants and config; no user input
    keys = GOLD_KEY_COLUMNS[table]
    nulls = ", ".join(f"t.`{name}`" if name in keys else f"CAST(NULL AS {kind}) AS `{name}`" for name, kind in GOLD_COLUMNS[table])
    on = " AND ".join(f"u.`{key}` = t.`{key}`" for key in keys)
    return (
        f"SELECT *, false AS _gone FROM {view} UNION ALL "
        f"SELECT {nulls}, true AS _gone FROM {qualified_table(config, table)} t "  # nosec B608 - names from config and module constants
        "JOIN lineage_changed_tables c ON c.catalog = t.catalog AND c.namespace = t.namespace AND c.table_name = t.table_name "
        f"LEFT ANTI JOIN {view} u ON {on}"
    )


def merge_sql(config, table: str, source: str) -> str:
    """The ``MERGE INTO`` of a gold table from ``source`` (``source_sql``): update, insert, delete gone rows."""
    keys = GOLD_KEY_COLUMNS[table]
    names = [name for name, _ in GOLD_COLUMNS[table]]
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    updates = ", ".join(f"t.`{name}` = s.`{name}`" for name in names if name not in keys)
    columns, values = ", ".join(f"`{name}`" for name in names), ", ".join(f"s.`{name}`" for name in names)
    return (
        f"MERGE INTO {qualified_table(config, table)} t USING {source} s ON {condition} "  # nosec B608 - names from config and module constants
        f"WHEN MATCHED AND s._gone THEN DELETE WHEN MATCHED THEN UPDATE SET {updates} "
        f"WHEN NOT MATCHED AND NOT s._gone THEN INSERT ({columns}) VALUES ({values})"
    )


# %% [markdown]
# ## Run
#
# Each gold table is brought up to the same high-water mark; one failing doesn't stop the
# other, and the run then fails.

# %%
QUERIES = {TABLE_LATEST: table_latest_sql, COLUMN_LATEST: column_latest_sql}


def high_water(spark, config) -> Optional[datetime]:
    """The latest commit time of the silver tables, from Iceberg's snapshot metadata (no data scan)."""
    tables = [qualified_table(config, t) for t in (RUN_TABLE, DATASET_TABLE, COLUMN_TABLE)]
    parts = " UNION ALL ".join(f"SELECT max(committed_at) AS committed_at FROM {name}.snapshots" for name in tables)  # nosec B608 - names from config and module constants
    return spark.sql(f"SELECT max(committed_at) FROM ({parts})").first()[0]  # nosec B608 - names from config and module constants


def watermark(spark, config, table: str) -> Optional[datetime]:
    """How far a gold table has caught up (its latest ``source_loaded_at``)."""
    return spark.sql(f"SELECT max(source_loaded_at) FROM {qualified_table(config, table)}").first()[0]  # nosec B608 - names from config and module constants


def process_table(spark, config, table: str, until: datetime) -> dict:
    """Recompute the changed tables' rows of one gold table and merge them (no counts)."""
    spark.sql(create_table_sql(config, table))
    since = watermark(spark, config, table)
    record = {"table": qualified_table(config, table), "since": since.isoformat() if since else None, "until": until.isoformat()}
    if since is not None and since >= until:
        return {**record, "merged": False}
    spark.sql(changed_tables_sql(config, since, until)).createOrReplaceTempView("lineage_changed_tables")
    view = f"{table}_updates"
    spark.sql(QUERIES[table](config, until)).createOrReplaceTempView(view)
    spark.sql(source_sql(config, table, view)).createOrReplaceTempView(f"{view}_source")
    spark.sql(merge_sql(config, table, f"{view}_source"))
    return {**record, "merged": True}


def process(spark, config) -> dict:
    """Bring both gold tables up to silver's high-water mark; fail at the end if one failed."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = {"layer": "gold", "environment": getattr(config, "environment", None)}
    for silver in (RUN_TABLE, DATASET_TABLE, COLUMN_TABLE):
        if not spark.catalog.tableExists(qualified_table(config, silver)):
            raise RuntimeError(f"silver table {qualified_table(config, silver)} not found: run silver/silver_processing.py first")
    until = high_water(spark, config)
    results, failed = [], []
    for table in GOLD_TABLES:
        if until is None:
            results.append({"table": table, "merged": False})
            continue
        try:
            record = process_table(spark, config, table, until)
        except Exception as error:  # noqa: BLE001 - one gold table's failure must not stop the other
            logger.error("Gold processing of %s failed: %s", table, type(error).__name__)
            failed.append(table)
            results.append({"table": table, "failed": True, "error": type(error).__name__})
            continue
        logger.info("Gold processing of %s: %s", table, json.dumps(record, sort_keys=True))
        results.append(record)
    summary = {**base, "tables": results, "failed": failed}
    logger.info("Gold processing summary: %s", json.dumps(summary, sort_keys=True))
    if failed:
        raise RuntimeError("gold processing failed for: " + ", ".join(failed))
    return summary


# %% [markdown]
# ## Execution
#
# In Airflow, `start_spark_job` loads the environment's config and starts Spark; in
# Jupyter, the Initialization already defined `spark` and `config`. Spark is stopped at the
# end, also after a failure.

# %%
if __name__ == "__main__":
    # Importing this notebook from pytest must not start Spark.
    import sys

    if "ipykernel" not in sys.modules:
        from notebooks.common.job_runtime import start_spark_job

        spark, config = start_spark_job("gold_processing")
    try:
        process(spark, config)
    finally:
        spark.stop()
