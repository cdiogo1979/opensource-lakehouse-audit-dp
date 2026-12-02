# %% [markdown]
# # Airflow audit: silver processing
#
# This Jupytext `py:percent` notebook turns the Airflow rows that `bronze/bronze_ingestion.py`
# pulls into bronze into three silver tables in the environment's namespace:
#
# - `airflow_dag_run`: one row per DAG run, at its **latest** version: the data product,
#   environment and workflow from the DAG id (`<product>-main|uat-<workflow>`), who
#   triggered it and the actor type (`scheduler`, `person`, `product_writer`,
#   `platform_service`), state and `failed`, durations (run, queue, delay after it was due),
#   `conf` with secret-named values as `***`, and the argument names (`task.argument`);
# - `airflow_task_attempt`: one row per task try (current task instances and earlier tries
#   together), at its latest version: state, `attempted` (try > 0), `failed`, `retried`,
#   duration, operator, pool, queue, host;
# - `airflow_audit_log`: one row per audit log entry (insert-only): event and its category
#   (`task_state`, `cli`, `user_action`), the actor and actor type, the command line of CLI
#   events and `extra`, both with secret values as `***`.
#
# Changes come from Spark Structured Streaming on each bronze Iceberg table
# (`trigger(availableNow=True)`), remembered in the checkpoints
# `<checkpoint_path>/airflow/<source>` (both task sources feed `airflow_task_attempt`). Each
# micro-batch is read on the driver in chunks of at most 20000 rows, enriched with
# `notebooks/common/airflow_audit.py`, reduced to one row per key and merged:
#
# - runs and tries are **upserted** on their natural key, replacing a row only with a
#   newer `updated_at`; `event_date` (the partition) and `first_copied_at` are never
#   updated, so a row never moves between partitions;
# - the audit log is **insert-only** on `log_id`.
#
# Replays, retries and a lost checkpoint never create duplicates or older versions. A row
# without its key or `event_date` is skipped and counted. The first run creates the silver
# tables, partitioned by `event_date`. If one source fails, the others still run, and the run
# then fails. Logs one JSON record per source and a summary.
#
# Requires the bronze tables (run the `airflow_deploy` workflow first). In Airflow,
# `workflows/airflow/airflow_audit.json` runs it every hour after the bronze task (task
# `airflow_audit_load`). In Jupyter, run `bronze/bronze_ingestion.py` first. No task arguments.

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
# Standard imports and logging, and the shared audit logic.

# %%
import json
import logging
from datetime import datetime, timezone

from notebooks.common.airflow_audit import (
    SILVER_COLUMNS,
    SILVER_KEY_COLUMNS,
    SOURCES,
    UPSERT_TABLES,
    WRITE_ONCE_COLUMNS,
    bronze_columns,
    complete,
    enrich,
    first_per_key,
    latest_per_key,
)
from notebooks.common.audit_sql import as_tuple, chunked, ddl_columns

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# Every table lives in the environment's one namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`; the checkpoints are
# `<checkpoint_path>/airflow/<source>`.

# %%
PROJECT = "airflow"
CHECKPOINT_SCHEME = "s3ckpt://"
CHUNK_SIZE = 20_000


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


def checkpoint_location(config, source) -> str:
    """``<checkpoint_path>/airflow/<source>``: one per source, since two sources feed one table.

    Raises:
        ValueError: ``checkpoint_path`` is missing, empty, or not an ``s3ckpt://`` path.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ValueError(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path in the product's bucket, not {base!r}")
    return "/".join((base.rstrip("/"), PROJECT, source.name))


def targets(config, source) -> dict:
    """What one source's run reads and writes (logged)."""
    return {
        "source": source.name,
        "bronze": qualified_table(config, source.bronze_table),
        "silver": qualified_table(config, source.silver_table),
        "silver_location": table_location(config, source.silver_table),
        "checkpoint": checkpoint_location(config, source),
    }


# %% [markdown]
# ## Tables and merge
#
# The silver tables are partitioned by `event_date`, so the gold views can be partitioned in
# line with them. Runs and tries are upserted (latest `updated_at` wins); the audit log is
# insert-only.


# %%
def create_table_sql(config, table: str) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a silver table, partitioned by ``event_date``."""
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified_table(config, table)} ({ddl_columns(SILVER_COLUMNS[table])}) USING iceberg "
        f"PARTITIONED BY (event_date) LOCATION '{table_location(config, table)}' TBLPROPERTIES ('format-version'='2')"
    )


def check_bronze(spark, config, source) -> None:
    """Stop when the source's bronze table is missing."""
    table = qualified_table(config, source.bronze_table)
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"bronze table {table} not found: run the airflow_deploy workflow first")


def merge_sql(target: str, view: str, table: str) -> str:
    """The ``MERGE INTO`` of a silver table (AR-16, AR-17).

    Runs and tries: match on the natural key; a matched row is updated only by a newer
    ``updated_at`` (or when the stored one is null), never in ``event_date`` or
    ``first_copied_at``. The audit log: insert-only on ``log_id``.
    """
    keys = SILVER_KEY_COLUMNS[table]
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    insert = f"MERGE INTO {target} t USING {view} s ON {condition}"
    if table not in UPSERT_TABLES:
        return f"{insert} WHEN NOT MATCHED THEN INSERT *"
    updated = ", ".join(f"t.`{name}` = s.`{name}`" for name, _ in SILVER_COLUMNS[table] if name not in keys and name not in WRITE_ONCE_COLUMNS)
    return (
        f"{insert} WHEN MATCHED AND (t.`updated_at` IS NULL OR s.`updated_at` > t.`updated_at`) THEN UPDATE SET {updated} "  # nosec B608 - names from config and module constants
        "WHEN NOT MATCHED THEN INSERT *"
    )


# %% [markdown]
# ## Micro-batches
#
# A micro-batch is read on the driver in chunks (no Python UDFs: in Jupyter, Spark's Python
# workers don't have this repository on their import path). Each chunk is enriched, reduced
# to one row per key (the latest version; the first log row) and merged.


# %%
def prepare_rows(source, rows: list) -> tuple:
    """Enrich a chunk, drop rows without key or ``event_date``, keep one per key; returns (rows, skipped)."""
    table = source.silver_table
    enriched = [enrich(source, row) for row in rows]
    usable = [row for row in enriched if complete(row, table)]
    keys = SILVER_KEY_COLUMNS[table]
    unique = latest_per_key(usable, keys) if table in UPSERT_TABLES else first_per_key(usable, keys)
    return unique, len(enriched) - len(usable)


def merge_chunk(session, config, source, rows: list, loaded_at: datetime) -> tuple:
    """Enrich, reduce and merge one chunk of bronze rows; returns (rows merged, rows skipped)."""
    table = source.silver_table
    unique, skipped = prepare_rows(source, rows)
    if not unique:
        return 0, skipped
    for row in unique:
        row["loaded_at"] = loaded_at
    view = f"{source.name}_updates"
    columns = SILVER_COLUMNS[table]
    session.createDataFrame([as_tuple(row, columns) for row in unique], ddl_columns(columns)).createOrReplaceTempView(view)
    session.sql(merge_sql(qualified_table(config, table), view, table))
    return len(unique), skipped


def merge_batch_rows(session, config, source, rows, counts: dict, loaded_at: datetime, size: int = CHUNK_SIZE) -> None:
    """Enrich and merge every row of one micro-batch, adding to ``counts``."""
    for chunk in chunked(rows, size):
        counts["rows_read"] += len(chunk)
        merged, skipped = merge_chunk(session, config, source, chunk, loaded_at)
        counts["rows_merged"] += merged
        counts["rows_skipped"] += skipped


# %% [markdown]
# ## Streams
#
# Each stream reads the bronze snapshots appended since the last run and stops when it has
# caught up (`availableNow`). Times are handled in UTC.


# %%
def run_stream(spark, config, source, checkpoint: str) -> dict:
    """Stream one source's new bronze rows into silver; returns its counts."""
    counts = {"batches": 0, "rows_read": 0, "rows_merged": 0, "rows_skipped": 0}
    columns = [name for name, _ in bronze_columns(source)]

    def merge_batch(batch, batch_id):
        counts["batches"] += 1
        loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
        merge_batch_rows(batch.sparkSession, config, source, batch.select(*columns).toLocalIterator(), counts, loaded_at)

    stream = spark.readStream.format("iceberg").option("streaming-skip-delete-snapshots", "true").load(qualified_table(config, source.bronze_table))
    query = stream.writeStream.foreachBatch(merge_batch).option("checkpointLocation", checkpoint).trigger(availableNow=True).start()
    query.awaitTermination()
    return counts


def process_source(spark, config, source) -> dict:
    """Check bronze, create silver if needed, and stream one source."""
    target = targets(config, source)
    check_bronze(spark, config, source)
    spark.sql(create_table_sql(config, source.silver_table))
    return {**target, **run_stream(spark, config, source, target["checkpoint"])}


def process(spark, config) -> dict:
    """Process every source in order, log, and fail at the end if any source failed."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = {"layer": "silver", "environment": getattr(config, "environment", None)}
    logger.info("Silver processing start: %s", json.dumps(base, sort_keys=True))
    results, failed = [], []
    for source in SOURCES:
        try:
            record = process_source(spark, config, source)
        except Exception as error:  # noqa: BLE001 - one source's failure must not stop the others
            logger.error("Silver processing of %s failed: %s", source.name, type(error).__name__)
            failed.append(source.name)
            results.append({"source": source.name, "failed": True, "error": type(error).__name__})
            continue
        logger.info("Silver processing of %s: %s", source.name, json.dumps(record, sort_keys=True))
        results.append(record)
    summary = {**base, "sources": results, "failed": failed}
    logger.info("Silver processing summary: %s", json.dumps(summary, sort_keys=True))
    if failed:
        raise RuntimeError("silver processing failed for: " + ", ".join(failed))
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

        spark, config = start_spark_job("silver_processing")
    try:
        process(spark, config)
    finally:
        spark.stop()
