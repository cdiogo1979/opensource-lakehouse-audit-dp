# %% [markdown]
# # StarRocks audit: silver processing
#
# This Jupytext `py:percent` notebook turns the StarRocks audit rows that
# `bronze/bronze_ingestion.py` pulls into bronze (`starrocks_audit_event_fe_brz`) into two silver
# tables in the environment's namespace:
#
# - `starrocks_audit_event`: one row per audit event (query, connection, or
#   `unparsed` when the payload can't be read), with the full SQL text
#   (credentials redacted), the masked SQL text (literals as `?`), the statement
#   category, the actor type (person, product writer, platform service), and the
#   data product and environment the event belongs to;
# - `starrocks_audit_table_access`: one row per event and table it names.
#
# Changes come from Spark Structured Streaming on the bronze Iceberg table
# (`trigger(availableNow=True)`), remembered in the checkpoint
# `<checkpoint_path>/starrocks/starrocks_audit_event`. Each micro-batch stays a DataFrame
# (nothing is collected to the driver): it is enriched with `notebooks/common/audit_sql.py`
# as a Python UDF, deduplicated by `event_key` (bronze holds some
# rows twice, from the bronze task's lookback) and merged **insert-only**:
# silver rows are never updated or deleted, so retries, replays and a lost
# checkpoint never create duplicates. The first run creates both silver tables,
# partitioned by `event_date`. It logs one JSON record at the start and a summary
# at the end (rows read, events inserted, unparsed rows, table accesses).
#
# Requires the bronze table (run the `starrocks_deploy` workflow first). In
# Airflow, `workflows/starrocks/starrocks_audit.json` runs it every hour after the
# bronze task (task `starrocks_audit_event_load`). In Jupyter, run
# `bronze/bronze_ingestion.py` first. No task arguments.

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
# Standard imports and logging, and the shared audit logic. Under `spark-submit` the
# repository root is on `PYTHONPATH`; in Jupyter the Initialization put it there.

# %%
import json
import logging
from datetime import datetime, timezone

from notebooks.common.spark_frames import apply_udf, first_per_key, merge, struct_ddl, with_loaded_at
from notebooks.common.audit_sql import (
    BRONZE_COLUMNS,
    EVENT_KEY_COLUMNS,
    SILVER_EVENT_COLUMNS,
    TABLE_ACCESS_COLUMNS,
    TABLE_ACCESS_KEY_COLUMNS,
    ddl_columns,
    silver_event_rows,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# Every table lives in the environment's one namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`; the checkpoint is
# `<checkpoint_path>/starrocks/starrocks_audit_event`.

# %%
PROJECT = "starrocks"
BRONZE_TABLE = "starrocks_audit_event_fe_brz"
EVENT_TABLE = "starrocks_audit_event"
ACCESS_TABLE = "starrocks_audit_table_access"
CHECKPOINT_SCHEME = "s3ckpt://"


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


def checkpoint_location(config) -> str:
    """``<checkpoint_path>/starrocks/starrocks_audit_event``.

    Raises:
        ValueError: ``checkpoint_path`` is missing, empty, or not an ``s3ckpt://`` path.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ValueError(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path in the product's bucket, not {base!r}")
    return "/".join((base.rstrip("/"), PROJECT, EVENT_TABLE))


def targets(config) -> dict:
    """What this run reads and writes (logged)."""
    return {
        "environment": getattr(config, "environment", None),
        "source": qualified_table(config, BRONZE_TABLE),
        "events": qualified_table(config, EVENT_TABLE),
        "events_location": table_location(config, EVENT_TABLE),
        "table_access": qualified_table(config, ACCESS_TABLE),
        "table_access_location": table_location(config, ACCESS_TABLE),
        "checkpoint": checkpoint_location(config),
    }


# %% [markdown]
# ## Tables and merge
#
# Both silver tables are partitioned by `event_date`, so the gold views can be
# partitioned in line with them. The merge only inserts rows whose key is absent.


# %%
def create_table_sql(config, table: str, columns) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a silver table, partitioned by ``event_date``."""
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified_table(config, table)} ({ddl_columns(columns)}) USING iceberg "
        f"PARTITIONED BY (event_date) LOCATION '{table_location(config, table)}' TBLPROPERTIES ('format-version'='2')"
    )


def ensure_silver_tables(spark, config) -> None:
    """Create both silver tables if they are missing."""
    spark.sql(create_table_sql(config, EVENT_TABLE, SILVER_EVENT_COLUMNS))
    spark.sql(create_table_sql(config, ACCESS_TABLE, TABLE_ACCESS_COLUMNS))


def check_bronze(spark, config) -> None:
    """Stop when the bronze table is missing (BR-34)."""
    source = qualified_table(config, BRONZE_TABLE)
    if not spark.catalog.tableExists(source):
        raise RuntimeError(f"bronze table {source} not found: run the starrocks_deploy workflow first")


def merge_sql(target: str, view: str, keys) -> str:
    """An insert-only ``MERGE INTO``: rows whose key is already in ``target`` are skipped (BR-32)."""
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    return f"MERGE INTO {target} t USING {view} s ON {condition} WHEN NOT MATCHED THEN INSERT *"


# %% [markdown]
# ## Micro-batches
#
# A micro-batch stays a DataFrame: each bronze row is enriched by the shared StarRocks rules
# (tokenizer, masking, categories, actors, referenced tables) as one Python UDF
# (`audit_sql.silver_event_rows`) that returns the event and its table accesses; one event per
# key is kept (the earliest copy), one access per key, and both are merged from temporary views.


# %%
UDF_TYPE = f"struct<event:{struct_ddl(SILVER_EVENT_COLUMNS)},accesses:array<{struct_ddl(TABLE_ACCESS_COLUMNS)}>>"


def silver_frames(enriched, loaded_at: datetime) -> tuple:
    """``(events, accesses)`` DataFrames from the enriched micro-batch (nothing is collected)."""
    events = first_per_key(enriched.select("_r.event.*"), EVENT_KEY_COLUMNS, ["first_copied_at ASC NULLS LAST"])
    accesses = first_per_key(enriched.selectExpr("explode(_r.accesses) AS a").select("a.*"), TABLE_ACCESS_KEY_COLUMNS, ["event_time ASC NULLS LAST"])
    return with_loaded_at(events, SILVER_EVENT_COLUMNS, loaded_at), accesses


def merge_batch(batch, config, loaded_at: datetime) -> None:
    """Enrich one micro-batch and merge it into both silver tables (no counts).

    Nothing is cached: a cached batch keeps its column lineage but hides the bronze table from
    OpenLineage's table-level inputs, so each MERGE evaluates the (small) micro-batch itself.
    """
    names = [name for name, _ in BRONZE_COLUMNS]
    events, accesses = silver_frames(apply_udf(batch.select(*names), names, silver_event_rows, UDF_TYPE), loaded_at)
    for table, keys, frame in ((EVENT_TABLE, EVENT_KEY_COLUMNS, events), (ACCESS_TABLE, TABLE_ACCESS_KEY_COLUMNS, accesses)):
        view = f"{table}_updates"
        merge(frame, view, merge_sql(qualified_table(config, table), view, keys))


# %% [markdown]
# ## Stream
#
# The stream reads the bronze snapshots appended since the last run and stops when
# it has caught up (`availableNow`). Times are handled in UTC.


# %%
def new_counts() -> dict:
    """Zeroed run counters (micro-batches only: rows come from Spark's progress metrics)."""
    return {"batches": 0}


def run_stream(spark, config, checkpoint: str) -> dict:
    """Stream the new bronze rows into silver; returns the run's counts."""
    counts = new_counts()
    source = qualified_table(config, BRONZE_TABLE)

    def on_batch(batch, batch_id):
        counts["batches"] += 1
        merge_batch(batch, config, datetime.now(timezone.utc).replace(tzinfo=None))

    query = (
        spark.readStream.format("iceberg")
        .option("streaming-skip-delete-snapshots", "true")
        .load(source)
        .writeStream.foreachBatch(on_batch)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    return counts


def process(spark, config) -> dict:
    """Check bronze, create silver if needed, stream, and log; returns the summary record."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    target = targets(config)
    logger.info("Silver processing start: %s", json.dumps({"layer": "silver", **target}, sort_keys=True))
    check_bronze(spark, config)
    ensure_silver_tables(spark, config)
    counts = run_stream(spark, config, target["checkpoint"])
    record = {"layer": "silver", **target, **counts}
    logger.info("Silver processing summary: %s", json.dumps(record, sort_keys=True))
    return record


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

        spark, config = start_spark_job("silver_processing")
    try:
        process(spark, config)
    finally:
        spark.stop()
