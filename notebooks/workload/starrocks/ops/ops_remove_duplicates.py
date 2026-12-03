# %% [markdown]
# # StarRocks query audit: remove duplicate silver rows
#
# This Jupytext `py:percent` notebook removes duplicate rows from the two insert-only silver
# tables, `starrocks_audit_event` (one row per `event_key` and `event_date`) and
# `starrocks_audit_table_access` (one row per event and referenced table). Two loads running at
# the same time through one checkpoint can insert the same rows twice, as two catch-up runs of
# `audit-main-starrocks_audit` did on 2026-12-02. Only the `event_date` partitions that hold a
# duplicate key are rewritten, keeping one row per key (for events the earliest `loaded_at`), in
# one commit per table; see `notebooks/common/dedup_tables.py`. With no duplicates nothing
# changes. The StarRocks views show the result after their next refresh.
#
# It runs only when the task argument `confirm` is the environment's name (`uat` or `prod`; `dev`
# in Jupyter). In Airflow, trigger the manual workflow `starrocks_remove_duplicates` and enter
# `{"starrocks_remove_duplicates": {"confirm": "prod"}}` in the form's `task_args` field (`uat` in
# `audit-uat-...`), outside `starrocks_audit`'s run (minutes 20 to 30). Logs one JSON record per
# table.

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
# Standard imports and logging, the shared deduplication and the silver tables' columns and keys.

# %%
import json
import logging
import sys

from notebooks.common.audit_sql import EVENT_KEY_COLUMNS, SILVER_EVENT_COLUMNS, TABLE_ACCESS_COLUMNS, TABLE_ACCESS_KEY_COLUMNS
from notebooks.common.dedup_tables import remove_duplicates
from notebooks.common.reset_tables import ResetRefused

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Task arguments
#
# `confirm` must be the environment's name; there is no default.

# %%
# The arguments this job accepts: the environment's name, to confirm the rewrite.
TASK_ARGS_DEFINITION = {"confirm": {"required": True}}

# Jupyter only: this run's values, as strings.
TASK_ARGS_VALUES = {"confirm": ""}

# %% [markdown]
# ## Tables
#
# Each silver table with its columns, its key (which includes the partition `event_date`) and
# which copy of a duplicate is kept. Table-access duplicates are identical rows.

# %%
TABLES = (
    ("starrocks_audit_event", [name for name, _ in SILVER_EVENT_COLUMNS], list(EVENT_KEY_COLUMNS), ["loaded_at", "first_copied_at"]),
    ("starrocks_audit_table_access", [name for name, _ in TABLE_ACCESS_COLUMNS], list(TABLE_ACCESS_KEY_COLUMNS), ["event_time"]),
)


def process(spark, config, confirm) -> list:
    """Remove the duplicate rows of both silver tables; returns the logged records."""
    records = []
    for table, columns, keys, order_by in TABLES:
        record = remove_duplicates(spark, config, table, columns, keys, order_by, confirm)
        logger.info("Duplicates removed: %s", json.dumps(record, sort_keys=True))
        records.append(record)
    return records


# %% [markdown]
# ## Execution
#
# Reads the task arguments (the run configuration in Airflow, `TASK_ARGS_VALUES` in
# Jupyter). In Airflow, `start_spark_job` loads the environment's config and starts Spark; in
# Jupyter, the Initialization already defined `spark` and `config`. Spark is stopped at the
# end, also after a failure.

# %%
if __name__ == "__main__":
    # Importing this notebook from pytest must not start Spark or parse arguments.
    from notebooks.common.cli import parse_task_args

    arguments = parse_task_args(TASK_ARGS_DEFINITION, prog="ops_remove_duplicates.py")
    if "ipykernel" not in sys.modules:
        from notebooks.common.job_runtime import start_spark_job

        spark, config = start_spark_job("ops_remove_duplicates")
    try:
        process(spark, config, arguments.get("confirm"))
    except ResetRefused as error:
        if "ipykernel" in sys.modules:
            raise
        print(f"ops_remove_duplicates.py: {error}", file=sys.stderr)
        raise SystemExit(2) from None
    finally:
        spark.stop()
