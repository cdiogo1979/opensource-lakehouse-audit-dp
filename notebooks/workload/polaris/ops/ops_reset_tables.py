# %% [markdown]
# # Polaris catalog audit: reset the tables for a fresh load
#
# This Jupytext `py:percent` notebook empties every bronze, silver and gold table of the
# `polaris` subproject in the environment's namespace and deletes its checkpoints
# (`<checkpoint_path>/polaris`), so the next `polaris_audit` run loads everything the source
# still holds again (Polaris keeps its audit rows 30 days, so older rows are lost). The tables, their schemas and the StarRocks views over them
# stay; the views show the reloaded rows after their next refresh. See
# `notebooks/common/reset_tables.py` for the steps.
#
# **Irreversible.** It runs only when the task argument `confirm` is the environment's name
# (`uat` or `prod`; `dev` in Jupyter). In Airflow, trigger the manual workflow `polaris_reset`
# and enter `{"polaris_reset_tables": {"confirm": "uat"}}` in the form's `task_args` field
# (`prod` in `audit-main-...`; as raw JSON configuration, wrap it in `{"task_args": ...}`),
# between two `polaris_audit` runs. Logs one JSON record.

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
# Standard imports and logging, the shared reset logic and the subproject's table names.

# %%
import json
import logging
import sys

from notebooks.common.polaris_audit import SOURCES
from notebooks.common.reset_tables import ResetRefused, reset

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger(__name__)

# %% [markdown]
# ## Task arguments
#
# `confirm` must be the environment's name; there is no default.

# %%
# The arguments this job accepts: the environment's name, to confirm the reset.
TASK_ARGS_DEFINITION = {"confirm": {"required": True}}

# Jupyter only: this run's values, as strings.
TASK_ARGS_VALUES = {"confirm": ""}

# %% [markdown]
# ## Tables
#
# Every table of the subproject, bronze first.

# %%
PROJECT = "polaris"
TABLES = tuple(dict.fromkeys(t for source in SOURCES for t in (source.bronze_table, source.silver_table)))


def process(spark, config, confirm) -> dict:
    """Reset the subproject's tables and checkpoints; returns the logged record."""
    record = reset(spark, config, PROJECT, TABLES, confirm)
    logger.info("Reset: %s", json.dumps(record, sort_keys=True))
    return record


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

    arguments = parse_task_args(TASK_ARGS_DEFINITION, prog="ops_reset_tables.py")
    if "ipykernel" not in sys.modules:
        from notebooks.common.job_runtime import start_spark_job

        spark, config = start_spark_job("ops_reset_tables")
    try:
        process(spark, config, arguments.get("confirm"))
    except ResetRefused as error:
        if "ipykernel" in sys.modules:
            raise
        print(f"ops_reset_tables.py: {error}", file=sys.stderr)
        raise SystemExit(2) from None
    finally:
        spark.stop()
