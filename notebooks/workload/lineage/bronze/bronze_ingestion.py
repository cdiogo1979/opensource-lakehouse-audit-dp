# %% [markdown]
# # Spark lineage audit: bronze ingestion
#
# This Jupytext `py:percent` notebook appends the platform's OpenLineage event files to the
# bronze table `lineage_openlineage_event_s3_brz` in the environment's namespace.
#
# Every Spark session of the platform (Airflow runs and Jupyter, every product) writes one
# JSON event per object to the lineage bucket (`lineage_source`, default
# `s3a://lakehouse-lineage/`), as `<product>/<environment>/<yyyy-mm-dd>/<root-run-id>/<epoch-ms>.json`,
# kept 30 days. The platform mounts this product's read-only key for that bucket, because
# `data-products/audit.yaml` reads `platform_sources.spark_lineage`; the session sets it as the
# S3A key of that bucket only.
#
# A Spark Structured Streaming file source (`text`, `wholetext`) reads only the files that
# are new since the last run (`trigger(availableNow=True)`), remembered in the checkpoint
# `<checkpoint_path>/lineage/lineage_openlineage_event_s3_brz`. It accepts files up to 31 days
# old, so a catch-up after a gap skips nothing the bucket still has. Every file becomes one row;
# its fields are computed by Spark SQL (nothing is collected on the driver):
#
# - `object_key` and, from it, `product`, `environment`, `object_date` and `root_run_id`;
# - `event_time`, `event_type`, `run_id`, `job_namespace`, `job_name` from the event;
# - `payload` (the event JSON), `parse_error` (`invalid_key` or `invalid_event`; such files
#   are kept, never dropped), `file_modified_at`, `copied_at`, `copy_task` (the Airflow task `<dag_id>.<task_id>`, or `jupyter.bronze_ingestion`).
#
# Every environment of this product reads the same bucket (one platform), into its own
# namespace. Logs one JSON record with the files appended.
#
# Requires the bronze table (run the `lineage_deploy` workflow first). In Airflow,
# `workflows/lineage/lineage_audit.json` runs it every hour (task `lineage_audit_brz_load`).
# No task arguments.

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
# Standard imports and logging, Spark SQL functions, and the shared lineage audit module.

# %%
import json
import logging

from notebooks.common.job_runtime import copy_task
from notebooks.common.lineage_audit import BRONZE_COLUMNS, BRONZE_TABLE, KEY_PATTERN, MAX_FILE_AGE, bucket_prefix, source_path

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Names
#
# The table lives in the environment's namespace; the checkpoint is
# `<checkpoint_path>/lineage/lineage_openlineage_event_s3_brz`.

# %%
PROJECT = "lineage"
LOADER = "bronze_ingestion"
CHECKPOINT_SCHEME = "s3ckpt://"


def qualified_table(config, table: str) -> str:
    """``<catalog_name>.<database_name>.<table>`` from the environment config."""
    return f"{config['catalog_name']}.{config['database_name']}.{table}"


def checkpoint_location(config) -> str:
    """``<checkpoint_path>/lineage/<bronze table>``.

    Raises:
        ValueError: ``checkpoint_path`` is missing, empty, or not an ``s3ckpt://`` path.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ValueError(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path in the product's bucket, not {base!r}")
    return "/".join((base.rstrip("/"), PROJECT, BRONZE_TABLE))


def targets(config) -> dict:
    """What the run reads and writes (logged; no secret)."""
    return {
        "source": source_path(config),
        "bronze": qualified_table(config, BRONZE_TABLE),
        "checkpoint": checkpoint_location(config),
    }


# %% [markdown]
# ## Bronze rows
#
# The SQL expressions of every bronze column, in contract order (LR-4, LR-5). `parse_error`
# is `invalid_key` when the key doesn't match `KEY_PATTERN`, `invalid_event` when the event
# has no `eventType` or `run.runId`.


# %%
def sql_text(value: str) -> str:
    """A Spark SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def column_expressions(config) -> list:
    """``SELECT`` expressions over ``payload``, ``file_path`` and ``file_modified_at``."""
    prefix = bucket_prefix(config)
    key = f"CASE WHEN startswith(file_path, {sql_text(prefix)}) THEN substring(file_path, {len(prefix) + 1}) END"
    pattern = sql_text(KEY_PATTERN)

    def part(group: int) -> str:
        return f"nullif(regexp_extract(object_key, {pattern}, {group}), '')"

    def field(path: str) -> str:
        return f"get_json_object(payload, {sql_text(path)})"

    expressions = {
        "object_key": key,
        "product": part(1),
        "environment": part(2),
        "object_date": f"try_to_timestamp({part(3)}, 'yyyy-MM-dd')",
        "root_run_id": part(4),
        "event_time": f"try_cast({field('$.eventTime')} AS TIMESTAMP)",
        "event_type": field("$.eventType"),
        "run_id": field("$.run.runId"),
        "job_namespace": field("$.job.namespace"),
        "job_name": field("$.job.name"),
        "payload": "payload",
        "parse_error": (
            f"CASE WHEN {part(1)} IS NULL OR try_to_timestamp({part(3)}, 'yyyy-MM-dd') IS NULL THEN 'invalid_key' "
            f"WHEN {field('$.eventType')} IS NULL OR {field('$.run.runId')} IS NULL THEN 'invalid_event' END"
        ),
        "file_modified_at": "file_modified_at",
        "copied_at": "current_timestamp()",
        "copy_task": sql_text(copy_task(LOADER)),
    }
    casts = {"object_date": "DATE"}
    return [f"CAST({expressions[name]} AS {casts.get(name, kind)}) AS `{name}`" for name, kind in BRONZE_COLUMNS]


def check_bronze(spark, config) -> None:
    """Stop when the bronze table is missing."""
    table = qualified_table(config, BRONZE_TABLE)
    if not spark.catalog.tableExists(table):
        raise RuntimeError(f"bronze table {table} not found: run the lineage_deploy workflow first")


def bronze_stream(spark, config):
    """The file stream of new event files with the bronze columns."""
    files = spark.readStream.format("text").option("wholetext", "true").option("maxFileAge", MAX_FILE_AGE).load(source_path(config))
    framed = files.selectExpr("value AS payload", "_metadata.file_path AS file_path", "_metadata.file_modification_time AS file_modified_at")
    return framed.selectExpr(*column_expressions(config))


# %% [markdown]
# ## Stream
#
# Appends the new files and stops when it has caught up (`availableNow`). Times are in UTC.


# %%
def process(spark, config) -> dict:
    """Append every new event file to bronze; returns the logged record."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    target = targets(config)
    check_bronze(spark, config)
    query = bronze_stream(spark, config).writeStream.format("iceberg").outputMode("append").option("checkpointLocation", target["checkpoint"]).trigger(availableNow=True).toTable(target["bronze"])
    query.awaitTermination()
    progress = [p for p in (query.recentProgress or []) if p]
    files = sum(int(p.get("numInputRows", 0) or 0) for p in progress) if progress and isinstance(progress[0], dict) else None
    record = {"layer": "bronze", "environment": getattr(config, "environment", None), **target, "batches": len(progress), "files": files}
    logger.info("Bronze ingestion: %s", json.dumps(record, sort_keys=True))
    return record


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

        spark, config = start_spark_job("bronze_ingestion")
    try:
        process(spark, config)
    finally:
        spark.stop()
