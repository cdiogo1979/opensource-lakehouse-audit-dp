"""Removing duplicate silver rows (notebooks/common/dedup_tables.py, ops/ops_remove_duplicates.py)."""

import importlib.util
import json
from pathlib import Path

import pytest

from notebooks.common import dedup_tables as dt
from notebooks.common.audit_sql import EVENT_KEY_COLUMNS, TABLE_ACCESS_KEY_COLUMNS
from notebooks.common.config_loader import EnvironmentConfig
from notebooks.common.reset_tables import ResetRefused

ROOT = Path(__file__).resolve().parents[2]
CONFIG = EnvironmentConfig(environment="prod", settings={"catalog_name": "lakehouse", "database_name": "audit_lh"})


class FakeSpark:
    """Records the query and the overwrite of each write."""

    def __init__(self):
        self.writes = []

    def sql(self, query):
        spark = self

        class Frame:
            def writeTo(self, table):  # noqa: N802 - PySpark's name
                class Writer:
                    def overwritePartitions(self):  # noqa: N802 - PySpark's name
                        spark.writes.append((table, query))

                return Writer()

        return Frame()


def load_notebook():
    path = ROOT / "notebooks/workload/starrocks/ops/ops_remove_duplicates.py"
    spec = importlib.util.spec_from_file_location("starrocks_ops_remove_duplicates", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_query_keeps_the_first_row_per_key_in_partitions_with_duplicates_only():
    query = dt.deduplicated_query("lakehouse.audit_lh.t", ["k", "event_date", "user", "loaded_at"], ["k", "event_date"], ["loaded_at"])
    assert query.startswith("SELECT `k`, `event_date`, `user`, `loaded_at` FROM (")
    assert "row_number() OVER (PARTITION BY `k`, `event_date` ORDER BY `loaded_at` ASC NULLS LAST) AS dedup_rank" in query
    assert "WHERE `event_date` IN (SELECT DISTINCT `event_date` FROM (SELECT `event_date` FROM lakehouse.audit_lh.t GROUP BY `k`, `event_date` HAVING count(*) > 1) d)" in query
    assert query.endswith(") ranked WHERE dedup_rank = 1")


@pytest.mark.parametrize(
    "table, columns, keys, order",
    [
        ("lakehouse.audit_lh.t", ["k", "event_date"], ["k"], ["k"]),  # keys without the partition
        ("lakehouse.audit_lh.t", ["k", "event_date"], ["k", "event_date"], ["missing"]),  # order not a column
        ("lakehouse.audit_lh.t", ["k", "event_date", "x; drop"], ["k", "event_date"], ["k"]),  # bad column name
        ("t; drop", ["k", "event_date"], ["k", "event_date"], ["k"]),  # bad table
        ("lakehouse.audit_lh.t", [], ["k", "event_date"], ["k"]),
    ],
)
def test_invalid_names_or_keys_are_refused(table, columns, keys, order):
    with pytest.raises(ResetRefused):
        dt.deduplicated_query(table, columns, keys, order)


def test_a_rewrite_needs_the_environment_as_confirmation():
    spark = FakeSpark()
    for confirm in (None, "", "uat", "PROD"):
        with pytest.raises(ResetRefused):
            dt.remove_duplicates(spark, CONFIG, "t", ["k", "event_date"], ["k", "event_date"], ["k"], confirm)
    assert spark.writes == []
    record = dt.remove_duplicates(spark, CONFIG, "t", ["k", "event_date"], ["k", "event_date"], ["k"], "prod")
    assert spark.writes[0][0] == "lakehouse.audit_lh.t" and record["table"] == "lakehouse.audit_lh.t"


def test_the_notebook_rewrites_both_silver_tables_on_their_merge_keys():
    notebook = load_notebook()
    spark = FakeSpark()
    records = notebook.process(spark, CONFIG, "prod")
    assert [table for table, _ in spark.writes] == ["lakehouse.audit_lh.starrocks_audit_event", "lakehouse.audit_lh.starrocks_audit_table_access"]
    assert records[0]["keys"] == list(EVENT_KEY_COLUMNS) and records[0]["kept_first_by"] == ["loaded_at", "first_copied_at"]
    assert records[1]["keys"] == list(TABLE_ACCESS_KEY_COLUMNS)


def test_the_workflow_is_manual_with_one_confirmed_task():
    spec = json.loads((ROOT / "workflows/starrocks/starrocks_remove_duplicates.json").read_text())
    assert spec["name"] == "starrocks_remove_duplicates" and spec["schedule"] is None and len(spec["description"]) <= 500
    assert spec["tasks"] == [{"name": "starrocks_remove_duplicates", "entrypoint": "ops/ops_remove_duplicates.py"}]
    assert '"starrocks_remove_duplicates": {"confirm"' in spec["description"]
