# %% [markdown]
# # Spark lineage audit: silver processing
#
# This Jupytext `py:percent` notebook turns the OpenLineage events that
# `bronze/bronze_ingestion.py` appends to bronze into three silver tables in the
# environment's namespace:
#
# - `lineage_run`: one row per OpenLineage run: the application run of a Spark session, or
#   one action (a write or SQL statement) in it. Product and environment, the job, its level
#   (`application`, `action`), the parent run, the root Airflow DAG and task (none for
#   Jupyter), the Spark application ID (the join to the Polaris reports), app name and user,
#   the SQL text with credentials as `'***'`, the final state, start, end and duration;
# - `lineage_dataset`: one row per run, direction (`input`, `output`) and dataset: resolved to
#   `catalog`, `namespace`, `table_name`, with the Iceberg snapshot ID, row and file counts,
#   and `self_reference` for an input that is also the run's output (the target of a
#   `foreachBatch` `MERGE`, whose real source Spark doesn't report);
# - `lineage_column`: one row per run, output column, input column and transformation (column
#   lineage), with `self_reference` likewise.
#
# Each table has its own Spark Structured Streaming query on the bronze table
# (`trigger(availableNow=True)`), remembered in `<checkpoint_path>/lineage/<silver table>`.
# Each micro-batch is read on the driver in chunks of at most 20000 rows, parsed with
# `notebooks/common/lineage_audit.py`, reduced to one row per key and merged:
#
# - runs field by field: earliest start, latest end, the state of the most advanced event,
#   other values kept once known;
# - datasets: newer values replace older ones, nulls never replace known values,
#   `self_reference` once true stays true;
# - columns insert-only.
#
# `event_date` (the partition, the day in the object key) and `first_copied_at` are never
# updated. Replays, reordered events, retries and a lost checkpoint give the same rows.
# Bronze rows with a `parse_error` or an unreadable event are skipped and counted. If one
# table fails, the others still run, and the run then fails. Logs one JSON record per table
# and a summary (counts and names only, never event content).
#
# Requires the bronze table (run the `lineage_deploy` workflow first). In Airflow,
# `workflows/lineage/lineage_audit.json` runs it every hour after the bronze task (task
# `lineage_load`). In Jupyter, run `bronze/bronze_ingestion.py` first. No task arguments.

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
# Standard imports and logging, and the shared lineage audit logic.

# %%
import json
import logging
from datetime import datetime, timezone

from notebooks.common.audit_sql import as_tuple, chunked, ddl_columns
from notebooks.common.lineage_audit import (
    BRONZE_TABLE,
    COLUMN_TABLE,
    DATASET_VALUE_COLUMNS,
    RUN_STATE_COLUMNS,
    RUN_TABLE,
    RUN_TIME_COLUMNS,
    SILVER_COLUMNS,
    SILVER_KEY_COLUMNS,
    SILVER_TABLES,
    WRITE_ONCE_COLUMNS,
    silver_rows,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# Every table lives in the environment's one namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`; the checkpoints are
# `<checkpoint_path>/lineage/<silver table>`.

# %%
PROJECT = "lineage"
CHECKPOINT_SCHEME = "s3ckpt://"
CHUNK_SIZE = 20_000
BRONZE_READ_COLUMNS = ("object_date", "product", "environment", "root_run_id", "payload", "parse_error", "copied_at", "copy_task")


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


def checkpoint_location(config, table: str) -> str:
    """``<checkpoint_path>/lineage/<table>``: one per silver table, all three read the same bronze.

    Raises:
        ValueError: ``checkpoint_path`` is missing, empty, or not an ``s3ckpt://`` path.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ValueError(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path in the product's bucket, not {base!r}")
    return "/".join((base.rstrip("/"), PROJECT, table))


def targets(config, table: str) -> dict:
    """What one table's run reads and writes (logged)."""
    return {
        "table": table,
        "bronze": qualified_table(config, BRONZE_TABLE),
        "silver": qualified_table(config, table),
        "silver_location": table_location(config, table),
        "checkpoint": checkpoint_location(config, table),
    }


# %% [markdown]
# ## Tables and merge
#
# The silver tables are partitioned by `event_date`, so the gold views can be partitioned in
# line with them. The MERGE applies the same rules as `lineage_audit.combine_*` on the driver.


# %%
def create_table_sql(config, table: str) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a silver table, partitioned by ``event_date``."""
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified_table(config, table)} ({ddl_columns(SILVER_COLUMNS[table])}) USING iceberg "
        f"PARTITIONED BY (event_date) LOCATION '{table_location(config, table)}' TBLPROPERTIES ('format-version'='2')"
    )


def check_bronze(spark, config) -> None:
    """Stop when the bronze table is missing."""
    table = qualified_table(config, BRONZE_TABLE)
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"bronze table {table} not found: run the lineage_deploy workflow first")


MIN_TIME = "TIMESTAMP'0001-01-01 00:00:00'"


def _run_updates() -> list:
    """``SET`` clauses of a run (LR-9 to LR-11)."""
    wins = (
        "(s.`state_rank` > t.`state_rank` OR (s.`state_rank` = t.`state_rank` AND "
        f"(coalesce(s.`state_time`, {MIN_TIME}) > coalesce(t.`state_time`, {MIN_TIME}) OR "
        f"(coalesce(s.`state_time`, {MIN_TIME}) = coalesce(t.`state_time`, {MIN_TIME}) AND coalesce(s.`state`, '') > coalesce(t.`state`, '')))))"
    )
    started, ended = "least(t.`started_at`, s.`started_at`)", "greatest(t.`ended_at`, s.`ended_at`)"
    clauses = [f"t.`{name}` = CASE WHEN {wins} THEN s.`{name}` ELSE t.`{name}` END" for name in RUN_STATE_COLUMNS]
    clauses += [
        f"t.`started_at` = {started}",
        f"t.`ended_at` = {ended}",
        f"t.`duration_seconds` = CASE WHEN {ended} >= {started} THEN (unix_micros({ended}) - unix_micros({started})) / 1000000.0 END",
    ]
    fixed = set(SILVER_KEY_COLUMNS[RUN_TABLE]) | set(WRITE_ONCE_COLUMNS) | set(RUN_STATE_COLUMNS) | set(RUN_TIME_COLUMNS) | {"loaded_at"}
    clauses += [f"t.`{name}` = coalesce(t.`{name}`, s.`{name}`)" for name, _ in SILVER_COLUMNS[RUN_TABLE] if name not in fixed]
    return clauses + ["t.`loaded_at` = s.`loaded_at`"]


def _dataset_updates() -> list:
    """``SET`` clauses of a dataset row (LR-14, LR-15)."""
    newer = "(t.`event_time` IS NULL OR (s.`event_time` IS NOT NULL AND s.`event_time` > t.`event_time`))"
    clauses = [f"t.`{name}` = CASE WHEN {newer} THEN coalesce(s.`{name}`, t.`{name}`) ELSE coalesce(t.`{name}`, s.`{name}`) END" for name in DATASET_VALUE_COLUMNS]
    return clauses + [
        "t.`self_reference` = (coalesce(t.`self_reference`, false) OR coalesce(s.`self_reference`, false))",
        "t.`event_time` = greatest(t.`event_time`, s.`event_time`)",
        "t.`loaded_at` = s.`loaded_at`",
    ]


def merge_sql(target: str, view: str, table: str) -> str:
    """The ``MERGE INTO`` of a silver table (LR-18): runs and datasets upserted, columns insert-only."""
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in SILVER_KEY_COLUMNS[table])
    head = f"MERGE INTO {target} t USING {view} s ON {condition}"
    if table == COLUMN_TABLE:
        return f"{head} WHEN NOT MATCHED THEN INSERT *"
    updates = _run_updates() if table == RUN_TABLE else _dataset_updates()
    return f"{head} WHEN MATCHED THEN UPDATE SET {', '.join(updates)} WHEN NOT MATCHED THEN INSERT *"  # nosec B608 - names from config and module constants


# %% [markdown]
# ## Micro-batches
#
# A micro-batch is read on the driver in chunks (no Python UDFs: in Jupyter, Spark's Python
# workers don't have this repository on their import path). Each chunk is parsed, reduced to
# one row per key and merged.


# %%
def merge_chunk(session, config, table: str, rows: list, loaded_at: datetime) -> tuple:
    """Parse, reduce and merge one chunk of bronze rows; returns (rows merged, bronze rows skipped)."""
    unique, skipped = silver_rows(table, rows)
    if not unique:
        return 0, skipped
    for row in unique:
        row["loaded_at"] = loaded_at
    view = f"{table}_updates"
    columns = SILVER_COLUMNS[table]
    session.createDataFrame([as_tuple(row, columns) for row in unique], ddl_columns(columns)).createOrReplaceTempView(view)
    session.sql(merge_sql(qualified_table(config, table), view, table))
    return len(unique), skipped


def merge_batch_rows(session, config, table: str, rows, counts: dict, loaded_at: datetime, size: int = CHUNK_SIZE) -> None:
    """Parse and merge every row of one micro-batch, adding to ``counts``."""
    for chunk in chunked((row.asDict() if hasattr(row, "asDict") else row for row in rows), size):
        counts["rows_read"] += len(chunk)
        merged, skipped = merge_chunk(session, config, table, chunk, loaded_at)
        counts["rows_merged"] += merged
        counts["rows_skipped"] += skipped


# %% [markdown]
# ## Streams
#
# Each stream reads the bronze snapshots appended since its last run and stops when it has
# caught up (`availableNow`). Times are handled in UTC.


# %%
def run_stream(spark, config, table: str, checkpoint: str) -> dict:
    """Stream new bronze rows into one silver table; returns its counts."""
    counts = {"batches": 0, "rows_read": 0, "rows_merged": 0, "rows_skipped": 0}

    def merge_batch(batch, batch_id):
        counts["batches"] += 1
        loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
        merge_batch_rows(batch.sparkSession, config, table, batch.select(*BRONZE_READ_COLUMNS).toLocalIterator(), counts, loaded_at)

    stream = spark.readStream.format("iceberg").option("streaming-skip-delete-snapshots", "true").load(qualified_table(config, BRONZE_TABLE))
    query = stream.writeStream.foreachBatch(merge_batch).option("checkpointLocation", checkpoint).trigger(availableNow=True).start()
    query.awaitTermination()
    return counts


def process_table(spark, config, table: str) -> dict:
    """Create the silver table if needed and stream into it."""
    target = targets(config, table)
    spark.sql(create_table_sql(config, table))
    return {**target, **run_stream(spark, config, table, target["checkpoint"])}


def process(spark, config) -> dict:
    """Process every silver table in order, log, and fail at the end if any failed."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    base = {"layer": "silver", "environment": getattr(config, "environment", None)}
    logger.info("Silver processing start: %s", json.dumps(base, sort_keys=True))
    check_bronze(spark, config)
    results, failed = [], []
    for table in SILVER_TABLES:
        try:
            record = process_table(spark, config, table)
        except Exception as error:  # noqa: BLE001 - one table's failure must not stop the others
            logger.error("Silver processing of %s failed: %s", table, type(error).__name__)
            failed.append(table)
            results.append({"table": table, "failed": True, "error": type(error).__name__})
            continue
        logger.info("Silver processing of %s: %s", table, json.dumps(record, sort_keys=True))
        results.append(record)
    summary = {**base, "tables": results, "failed": failed}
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
