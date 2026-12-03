"""Remove duplicate rows from an insert-only silver table (the ``ops/ops_remove_duplicates.py`` notebooks).

Run as the product writer in Airflow (manual workflows ``<project>_remove_duplicates``). An
insert-only silver table should hold one row per key; two loads running at the same time through
one checkpoint can insert the same rows twice (2026-12-02: two catch-up runs of
``audit-main-starrocks_audit``). For one table this:

1. finds the ``event_date`` partitions that hold a key more than once;
2. keeps one row per key in those partitions: the first by ``order_by`` (for example the
   earliest ``loaded_at``);
3. overwrites only those partitions, in one Iceberg commit (dynamic partition overwrite).

Partitions without duplicates are not read back or rewritten. With no duplicates the result is
empty and nothing is replaced, so a second run changes nothing. All of it is one Spark SQL query
and one write: no rows are collected or counted on the driver.

It runs only when the task argument ``confirm`` equals the environment (as ``reset_tables``).
"""

from __future__ import annotations

import re
from typing import Iterable, Sequence

from notebooks.common.reset_tables import ResetRefused, checked_confirmation

PARTITION = "event_date"
_NAME = re.compile(r"[a-z][a-z0-9_]{0,127}")


def _names(kind: str, names: Iterable[str]) -> list:
    names = list(names)
    if not names or any(not isinstance(name, str) or not _NAME.fullmatch(name) for name in names):
        raise ResetRefused(f"invalid {kind}: {names!r}")
    return names


def _quoted(names: Iterable[str]) -> str:
    return ", ".join(f"`{name}`" for name in names)


def deduplicated_query(qualified_table: str, columns: Sequence[str], keys: Sequence[str], order_by: Sequence[str]) -> str:
    """The rows that replace the partitions holding duplicates: one row per key, first by ``order_by``.

    ``keys`` must include ``event_date`` (the partition), so a key never spans partitions.

    Raises:
        ResetRefused: invalid names, or ``event_date`` missing from the keys or the columns.
    """
    if not re.fullmatch(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", qualified_table):
        raise ResetRefused(f"invalid table {qualified_table!r}")
    columns, keys, order_by = _names("columns", columns), _names("keys", keys), _names("order", order_by)
    if PARTITION not in keys or PARTITION not in columns or not set(keys + order_by) <= set(columns):
        raise ResetRefused(f"keys and order must be columns, and keys must include {PARTITION}")
    key_list = _quoted(keys)
    order = ", ".join(f"`{name}` ASC NULLS LAST" for name in order_by)
    partitions = f"SELECT DISTINCT `{PARTITION}` FROM (SELECT `{PARTITION}` FROM {qualified_table} GROUP BY {key_list} HAVING count(*) > 1) d"  # nosec B608 - checked names
    return (
        f"SELECT {_quoted(columns)} FROM ("  # nosec B608 - names checked above
        f"SELECT *, row_number() OVER (PARTITION BY {key_list} ORDER BY {order}) AS dedup_rank "
        f"FROM {qualified_table} WHERE `{PARTITION}` IN ({partitions})"
        f") ranked WHERE dedup_rank = 1"
    )


def remove_duplicates(spark, config, table: str, columns: Sequence[str], keys: Sequence[str], order_by: Sequence[str], confirm: object) -> dict:
    """Rewrite the partitions of ``table`` that hold duplicate keys, keeping one row per key.

    Raises:
        ResetRefused: not confirmed for this environment, or invalid names.
    """
    environment = checked_confirmation(config, confirm)
    qualified = f"{config['catalog_name']}.{config['database_name']}.{_names('table', [table])[0]}"
    query = deduplicated_query(qualified, columns, keys, order_by)
    spark.sql(query).writeTo(qualified).overwritePartitions()
    return {"environment": environment, "table": qualified, "keys": list(keys), "kept_first_by": list(order_by)}
