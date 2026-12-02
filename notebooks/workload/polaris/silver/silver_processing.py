# %% [markdown]
# # Polaris audit: silver processing
#
# This Jupytext `py:percent` notebook turns the Polaris audit rows that
# `bronze/bronze_ingestion.py` pulls into bronze into three silver tables in the
# environment's namespace:
#
# - `polaris_catalog_event`: one row per catalog event (a `BEFORE_` and an `AFTER_` row per
#   Polaris call, sharing `request_id`), with `phase`, `operation` and its category
#   (`read`, `write`, `ddl`, `admin`, `config`, `other`), the principal and actor type
#   (person, product writer, platform service), the catalog, namespace and object, the data
#   product and environment, and the event's properties as JSON;
# - `polaris_scan_report`: one row per Iceberg scan report (table reads by Spark and by
#   StarRocks' catalog identity): snapshot, the filter as sent and masked (literals as `?`),
#   the projected columns, files and bytes, manifests;
# - `polaris_commit_report`: one row per Iceberg commit report (table writes): operation,
#   files, records and bytes added and removed.
#
# Changes come from Spark Structured Streaming on each bronze Iceberg table
# (`trigger(availableNow=True)`), remembered in the checkpoints
# `<checkpoint_path>/polaris/<silver table>`. Each micro-batch stays a DataFrame (nothing is
# collected to the driver): it is enriched with `notebooks/common/polaris_audit.py` as a Python UDF,
# deduplicated by id (bronze holds some rows twice, from the bronze task's lookback) and
# merged **insert-only**: silver rows are never updated or deleted, so retries, replays and
# a lost checkpoint never create duplicates. The first run creates the silver tables,
# partitioned by `event_date`. If one source fails, the others still run, and the run then
# fails. Logs one JSON record per source and a summary.
#
# Requires the bronze tables (run the `polaris_deploy` workflow first). In Airflow,
# `workflows/polaris/polaris_audit.json` runs it every hour after the bronze task (task
# `polaris_audit_load`). In Jupyter, run `bronze/bronze_ingestion.py` first. No task arguments.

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

from functools import partial

from notebooks.common.audit_sql import ddl_columns
from notebooks.common.polaris_audit import SILVER_COLUMNS, SILVER_KEY_COLUMNS, SOURCES, bronze_columns, silver_row
from notebooks.common.spark_frames import enrich, first_per_key, merge, with_loaded_at

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# Every table lives in the environment's one namespace, at
# `<storage_path>/<catalog_name>/<database_name>/<table>`; the checkpoints are
# `<checkpoint_path>/polaris/<silver table>`.

# %%
PROJECT = "polaris"
CHECKPOINT_SCHEME = "s3ckpt://"


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def table_location(config, table: str) -> str:
    """``<storage_path>/<catalog_name>/<database_name>/<table>``, joined by exactly one ``/``."""
    return "/".join((config["storage_path"].rstrip("/"), config["catalog_name"], config["database_name"], table))


def checkpoint_location(config, source) -> str:
    """``<checkpoint_path>/polaris/<silver table>``.

    Raises:
        ValueError: ``checkpoint_path`` is missing, empty, or not an ``s3ckpt://`` path.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ValueError(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path in the product's bucket, not {base!r}")
    return "/".join((base.rstrip("/"), PROJECT, source.silver_table))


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
# The silver tables are partitioned by `event_date`, so the gold views can be partitioned
# in line with them. The merge only inserts rows whose key is absent.


# %%
def create_table_sql(config, source) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a source's silver table, partitioned by ``event_date``."""
    table = source.silver_table
    return (
        f"CREATE TABLE IF NOT EXISTS {qualified_table(config, table)} ({ddl_columns(SILVER_COLUMNS[source.name])}) USING iceberg "
        f"PARTITIONED BY (event_date) LOCATION '{table_location(config, table)}' TBLPROPERTIES ('format-version'='2')"
    )


def check_bronze(spark, config, source) -> None:
    """Stop when the source's bronze table is missing (PR-27)."""
    table = qualified_table(config, source.bronze_table)
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"bronze table {table} not found: run the polaris_deploy workflow first")


def merge_sql(target: str, view: str, keys) -> str:
    """An insert-only ``MERGE INTO``: rows whose key is already in ``target`` are skipped (PR-20)."""
    condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in keys)
    return f"MERGE INTO {target} t USING {view} s ON {condition} WHEN NOT MATCHED THEN INSERT *"


# %% [markdown]
# ## Micro-batches
#
# A micro-batch stays a DataFrame: each bronze row is enriched by the shared Polaris rules as a
# Python UDF (`polaris_audit.silver_row`), one row per id is kept (the earliest copy), and the
# rows are merged from a temporary view; an id already in silver is skipped by the merge.


# %%
def silver_frame(batch, source, loaded_at: datetime):
    """The silver rows of one micro-batch DataFrame (nothing is collected)."""
    names = [name for name, _ in bronze_columns(source)]
    columns, keys = SILVER_COLUMNS[source.name], SILVER_KEY_COLUMNS[source.name]
    rows = enrich(batch.select(*names), names, partial(silver_row, source.name), columns)
    return with_loaded_at(first_per_key(rows, keys, ["first_copied_at ASC NULLS LAST"]), columns, loaded_at)


def merge_batch(batch, config, source, loaded_at: datetime) -> None:
    """Enrich and merge one micro-batch (no counts: one pass)."""
    view = f"{source.silver_table}_updates"
    merge(silver_frame(batch, source, loaded_at), view, merge_sql(qualified_table(config, source.silver_table), view, SILVER_KEY_COLUMNS[source.name]))


# %% [markdown]
# ## Streams
#
# Each stream reads the bronze snapshots appended since the last run and stops when it has
# caught up (`availableNow`). Times are handled in UTC.


# %%
def run_stream(spark, config, source, checkpoint: str) -> dict:
    """Stream one source's new bronze rows into silver; returns its counts."""
    counts = {"batches": 0}

    def on_batch(batch, batch_id):
        counts["batches"] += 1
        merge_batch(batch, config, source, datetime.now(timezone.utc).replace(tzinfo=None))

    stream = spark.readStream.format("iceberg").option("streaming-skip-delete-snapshots", "true").load(qualified_table(config, source.bronze_table))
    query = stream.writeStream.foreachBatch(on_batch).option("checkpointLocation", checkpoint).trigger(availableNow=True).start()
    query.awaitTermination()
    return counts


def process_source(spark, config, source) -> dict:
    """Check bronze, create silver if needed, and stream one source."""
    target = targets(config, source)
    check_bronze(spark, config, source)
    spark.sql(create_table_sql(config, source))
    return {**target, **run_stream(spark, config, source, target["checkpoint"])}


def process(spark, config) -> dict:
    """Process every source in order, log, and fail at the end if any source failed (PR-4)."""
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
