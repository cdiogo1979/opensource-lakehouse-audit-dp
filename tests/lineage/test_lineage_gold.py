"""The lineage gold notebook (latest lineage per table and per column, LR-24 to LR-28): SQL and incremental runs."""

from datetime import datetime
from types import SimpleNamespace

import pytest

from lineage_testing import load_notebook
from notebooks.common import lineage_audit as la
from notebooks.common.config_loader import EnvironmentConfig

gold = load_notebook("gold/gold_processing.py")
CONFIG = EnvironmentConfig(
    environment="uat",
    settings={"storage_path": "s3a://bucket-audit-uat/", "catalog_name": "lakehouse_uat", "database_name": "audit_lhuat", "checkpoint_path": "s3ckpt://bucket-audit-uat/checkpoints"},
)
UNTIL = datetime(2026, 12, 2, 12, 5, 1, 250000)
SINCE = datetime(2026, 12, 2, 11, 5)


def test_gold_tables_are_iceberg_tables_in_the_namespace():
    sql = gold.create_table_sql(CONFIG, la.TABLE_LATEST)
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lakehouse_uat.audit_lhuat.lineage_table_latest (`catalog` STRING")
    assert "LOCATION 's3a://bucket-audit-uat/lakehouse_uat/audit_lhuat/lineage_table_latest'" in sql and "PARTITIONED" not in sql


def test_changed_tables_come_from_every_silver_table_within_the_window():
    sql = gold.changed_tables_sql(CONFIG, SINCE, UNTIL)
    assert sql.count("loaded_at > TIMESTAMP '2026-12-02 11:05:00.000000'") == 3
    assert sql.count("loaded_at <= TIMESTAMP '2026-12-02 12:05:01.250000'") == 3
    for table in ("lineage_dataset", "lineage_run", "lineage_column"):
        assert f"lakehouse_uat.audit_lhuat.{table}" in sql
    assert "loaded_at >" not in gold.changed_tables_sql(CONFIG, None, UNTIL)


def test_the_latest_write_is_a_write_with_statistics_and_inputs_exclude_self_references():
    sql = gold.table_latest_sql(CONFIG, UNTIL)
    assert "WHERE d.direction = 'output' AND d.row_count IS NOT NULL" in sql
    assert "ORDER BY d.event_time DESC NULLS LAST, d.run_id DESC" in sql and "WHERE l.recency = 1" in sql
    assert "NOT i.self_reference" in sql and "JOIN lineage_changed_tables c" in sql
    assert "TIMESTAMP '2026-12-02 12:05:01.250000' AS source_loaded_at" in sql


def test_columns_take_the_latest_lineage_run_and_list_every_column_of_the_latest_write():
    sql = gold.column_latest_sql(CONFIG, UNTIL)
    assert "LATERAL VIEW explode(split(w.field_names, ','))" in sql and "dense_rank() OVER" in sql
    assert "WHERE NOT col.self_reference AND col.input_table IS NOT NULL" in sql and "WHERE x.recency = 1" in sql


def test_the_column_merge_deletes_only_gone_columns_of_recomputed_tables():
    sql = gold.merge_sql(CONFIG, la.COLUMN_LATEST, "v", [("lakehouse_uat", "default_lhuat", "tpch_region"), ("c", "n", "it's")])
    assert sql.startswith("MERGE INTO lakehouse_uat.audit_lhuat.lineage_column_latest t USING v s ON t.`catalog` = s.`catalog`")
    assert "AND t.`column_name` = s.`column_name` WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" in sql
    assert "WHEN NOT MATCHED BY SOURCE AND concat_ws('\\u0001', t.`catalog`, t.`namespace`, t.`table_name`) IN (" in sql
    assert "'c\u0001n\u0001it\\'s'" in sql and sql.endswith("THEN DELETE")
    assert "NOT MATCHED BY SOURCE" not in gold.merge_sql(CONFIG, la.TABLE_LATEST, "v", [("a", "b", "c")])


class GoldSpark:
    """Answers the watermark and change queries; records the rest."""

    def __init__(self, high_water, watermarks, changed):
        self.high_water, self.watermarks, self.changed, self.statements = high_water, watermarks, changed, []
        self.conf = SimpleNamespace(set=lambda *a: None)
        self.catalog = SimpleNamespace(tableExists=lambda name: True)

    def sql(self, statement):
        self.statements.append(statement)
        if statement.startswith("SELECT max(loaded_at)"):
            return SimpleNamespace(collect=lambda: [(self.high_water,)])
        if statement.startswith("SELECT max(source_loaded_at)"):
            table = statement.rsplit(".", 1)[1]
            return SimpleNamespace(collect=lambda: [(self.watermarks.get(table),)])
        if statement.startswith("SELECT catalog, namespace, table_name FROM lineage_changed_tables"):
            return SimpleNamespace(collect=lambda: self.changed)
        return SimpleNamespace(createOrReplaceTempView=lambda name: None, collect=lambda: [])

    def table(self, name):
        return SimpleNamespace(count=lambda: 7)


def test_a_run_recomputes_only_changed_tables_and_merges_them():
    spark = GoldSpark(UNTIL, {}, [("lakehouse_uat", "default_lhuat", "tpch_region")])
    summary = gold.process(spark, CONFIG)
    assert [(r["changed_tables"], r["rows"]) for r in summary["tables"]] == [(1, 7), (1, 7)]
    merges = [s for s in spark.statements if s.startswith("MERGE INTO")]
    assert len(merges) == 2 and "lineage_table_latest" in merges[0] and "NOT MATCHED BY SOURCE" in merges[1]


def test_nothing_changed_means_no_merge():
    spark = GoldSpark(UNTIL, {"lineage_table_latest": UNTIL, "lineage_column_latest": SINCE}, [])
    summary = gold.process(spark, CONFIG)
    assert [r["changed_tables"] for r in summary["tables"]] == [0, 0]
    assert not any(s.startswith("MERGE INTO") for s in spark.statements)
    empty = GoldSpark(None, {}, [])
    assert [r["rows"] for r in gold.process(empty, CONFIG)["tables"]] == [0, 0]


def test_one_failing_gold_table_doesnt_stop_the_other(monkeypatch):
    def process_table(spark, config, table, until):
        if table == la.TABLE_LATEST:
            raise OSError("boom")
        return {"table": table}

    monkeypatch.setattr(gold, "process_table", process_table)
    with pytest.raises(RuntimeError, match="lineage_table_latest"):
        gold.process(GoldSpark(UNTIL, {}, []), CONFIG)


def test_gold_needs_silver():
    spark = GoldSpark(UNTIL, {}, [])
    spark.catalog = SimpleNamespace(tableExists=lambda name: False)
    with pytest.raises(RuntimeError, match="silver_processing"):
        gold.process(spark, CONFIG)
