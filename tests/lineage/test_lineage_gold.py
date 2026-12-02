"""The lineage gold notebook (latest lineage per table and per column, LR-24 to LR-28): SQL and incremental runs."""

from datetime import datetime
from pathlib import Path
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


def test_gone_columns_of_recomputed_tables_are_deleted_by_markers_built_in_sql():
    source = gold.source_sql(CONFIG, la.COLUMN_LATEST, "v")
    assert source.startswith("SELECT *, false AS _gone FROM v UNION ALL SELECT t.`catalog`, t.`namespace`, t.`table_name`, t.`column_name`, CAST(NULL AS STRING) AS `product`")
    assert "JOIN lineage_changed_tables c ON" in source and "LEFT ANTI JOIN v u ON u.`catalog` = t.`catalog`" in source
    assert gold.source_sql(CONFIG, la.TABLE_LATEST, "v") == "SELECT *, false AS _gone FROM v"
    merge = gold.merge_sql(CONFIG, la.COLUMN_LATEST, "v_source")
    assert merge.startswith("MERGE INTO lakehouse_uat.audit_lhuat.lineage_column_latest t USING v_source s ON t.`catalog` = s.`catalog`")
    assert "WHEN MATCHED AND s._gone THEN DELETE WHEN MATCHED THEN UPDATE SET t.`product` = s.`product`" in merge
    assert "WHEN NOT MATCHED AND NOT s._gone THEN INSERT (`catalog`" in merge and "_gone`" not in merge.split("INSERT (")[1]


class GoldSpark:
    """Answers the high-water and watermark queries; records the rest."""

    def __init__(self, high_water, watermarks):
        self.high_water, self.watermarks, self.statements = high_water, watermarks, []
        self.conf = SimpleNamespace(set=lambda *a: None)
        self.catalog = SimpleNamespace(tableExists=lambda name: True)

    def sql(self, statement):
        self.statements.append(statement)
        if statement.startswith("SELECT max(committed_at)"):
            return SimpleNamespace(first=lambda: (self.high_water,))
        if statement.startswith("SELECT max(source_loaded_at)"):
            table = statement.rsplit(".", 1)[1]
            return SimpleNamespace(first=lambda: (self.watermarks.get(table),))
        return SimpleNamespace(createOrReplaceTempView=lambda name: None)


def test_a_run_recomputes_changed_tables_and_merges_without_counting_or_collecting():
    spark = GoldSpark(UNTIL, {})
    summary = gold.process(spark, CONFIG)
    assert [r["merged"] for r in summary["tables"]] == [True, True]
    assert "FROM lakehouse_uat.audit_lhuat.lineage_run.snapshots" in spark.statements[0]
    merges = [s for s in spark.statements if s.startswith("MERGE INTO")]
    assert len(merges) == 2 and "lineage_table_latest" in merges[0] and "s._gone THEN DELETE" in merges[1]
    text = Path(gold.__file__).read_text()
    assert ".count()" not in text and ".collect()" not in text


def test_nothing_new_in_silver_means_no_merge():
    spark = GoldSpark(UNTIL, {"lineage_table_latest": UNTIL, "lineage_column_latest": UNTIL})
    assert [r["merged"] for r in gold.process(spark, CONFIG)["tables"]] == [False, False]
    assert not any(s.startswith("MERGE INTO") for s in spark.statements)
    assert [r["merged"] for r in gold.process(GoldSpark(None, {}), CONFIG)["tables"]] == [False, False]


def test_one_failing_gold_table_doesnt_stop_the_other(monkeypatch):
    def process_table(spark, config, table, until):
        if table == la.TABLE_LATEST:
            raise OSError("boom")
        return {"table": table}

    monkeypatch.setattr(gold, "process_table", process_table)
    with pytest.raises(RuntimeError, match="lineage_table_latest"):
        gold.process(GoldSpark(UNTIL, {}), CONFIG)


def test_gold_needs_silver():
    spark = GoldSpark(UNTIL, {})
    spark.catalog = SimpleNamespace(tableExists=lambda name: False)
    with pytest.raises(RuntimeError, match="silver_processing"):
        gold.process(spark, CONFIG)
