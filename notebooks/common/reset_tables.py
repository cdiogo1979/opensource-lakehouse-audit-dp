"""Empty a subproject's tables and checkpoints for a fresh load (the ``ops/ops_reset_tables.py`` notebooks).

Run as the product writer in Airflow (manual workflows ``<project>_reset``), which may write
data and table properties but never drop tables. For every table of the subproject that
exists:

1. ``DELETE FROM`` the table (Iceberg removes every data file from the current snapshot);
2. expire every older snapshot (``system.expire_snapshots``, keeping only the empty current
   one), so a new stream on a bronze table can't read the old files again;

then the subproject's checkpoint folder ``<checkpoint_path>/<project>`` is deleted, so every
stream starts again. The silver streams read bronze with ``streaming-skip-delete-snapshots``,
so the empty current snapshot is skipped. The tables, their schemas and the StarRocks
materialized views over them stay; the next scheduled run reloads everything the source
still holds.

It runs only when the task argument ``confirm`` equals the environment (``uat``, ``prod`` or
``dev``), so a reset can't start by accident.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Iterable

CHECKPOINT_SCHEME = "s3ckpt://"
_NAME = re.compile(r"[a-z][a-z0-9_]{0,127}")


class ResetRefused(ValueError):
    """The reset was not confirmed for this environment, or its inputs are invalid."""


def checked_confirmation(config, confirm: object) -> str:
    """The environment, when ``confirm`` names it exactly.

    Raises:
        ResetRefused: ``confirm`` is missing or names another environment.
    """
    environment = getattr(config, "environment", None)
    if not isinstance(environment, str) or not environment or confirm != environment:
        raise ResetRefused(f"refusing to reset: set the task argument confirm to the environment ({environment!r}), not {confirm!r}")
    return environment


def checkpoint_folder(config, project: str) -> str:
    """``<checkpoint_path>/<project>``.

    Raises:
        ResetRefused: ``checkpoint_path`` is not an ``s3ckpt://`` path, or the project name is invalid.
    """
    base = config.get("checkpoint_path")
    if not isinstance(base, str) or not base.startswith(CHECKPOINT_SCHEME) or len(base.rstrip("/")) <= len(CHECKPOINT_SCHEME):
        raise ResetRefused(f"the environment config needs checkpoint_path, an {CHECKPOINT_SCHEME} path, not {base!r}")
    if not _NAME.fullmatch(project):
        raise ResetRefused(f"invalid project name {project!r}")
    return f"{base.rstrip('/')}/{project}"


def statements(config, table: str, now: datetime) -> list:
    """The SQL that empties one table and expires its older snapshots."""
    if not _NAME.fullmatch(table):
        raise ResetRefused(f"invalid table name {table!r}")
    catalog, database = config["catalog_name"], config["database_name"]
    cutoff = (now + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
    return [
        f"DELETE FROM {catalog}.{database}.{table}",  # nosec B608 - names from config and module constants; values are escaped literals
        f"CALL {catalog}.system.expire_snapshots(table => '{database}.{table}', older_than => TIMESTAMP '{cutoff}', retain_last => 1)",
    ]


def delete_folder(spark, uri: str) -> bool:
    """Delete a folder with Hadoop's file system for its scheme; ``True`` when something was deleted."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    filesystem = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return bool(filesystem.exists(path) and filesystem.delete(path, True))


def reset(spark, config, project: str, tables: Iterable[str], confirm: object, delete=delete_folder) -> dict:
    """Empty every existing table of ``project`` and delete its checkpoints; returns what was done.

    Raises:
        ResetRefused: Not confirmed for this environment, or invalid names.
    """
    environment = checked_confirmation(config, confirm)
    folder = checkpoint_folder(config, project)
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    result = {"environment": environment, "project": project, "tables": [], "checkpoints": folder}
    for table in tables:
        qualified = f"{config['catalog_name']}.{config['database_name']}.{table}"
        if not spark.catalog.tableExists(qualified):
            result["tables"].append({"table": table, "result": "absent"})
            continue
        rows = spark.table(qualified).count()
        for statement in statements(config, table, datetime.now(timezone.utc).replace(tzinfo=None)):
            spark.sql(statement)
        result["tables"].append({"table": table, "result": "emptied", "rows_deleted": rows})
    result["checkpoints_deleted"] = delete(spark, folder)
    return result
