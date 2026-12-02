"""The lineage notebooks (L2–L4) with fakes for Spark: deploy, bronze expressions, silver merges (LR-1 to LR-20)."""

import json
from pathlib import Path
from datetime import datetime
from types import SimpleNamespace

import pytest

from lineage_events import BRONZE
from lineage_testing import load_notebook
from notebooks.common import lineage_audit as la
from notebooks.common.config_loader import EnvironmentConfig

deploy = load_notebook("deploy/deploy_bronze_tables.py")
bronze = load_notebook("bronze/bronze_ingestion.py")
silver = load_notebook("silver/silver_processing.py")

SETTINGS = {
    "storage_path": "s3a://bucket-audit-uat/",
    "catalog_name": "lakehouse_uat",
    "database_name": "audit_lhuat",
    "checkpoint_path": "s3ckpt://bucket-audit-uat/checkpoints",
    "lineage_source": "s3a://lakehouse-lineage/",
}
CONFIG = EnvironmentConfig(environment="uat", settings=SETTINGS)
NOW = datetime(2026, 12, 2, 12, 5)


def test_the_notebooks_are_loaded_under_their_own_names():
    for notebook in (deploy, bronze, silver):
        assert notebook.__name__.startswith("lineage_")


# --- Deploy -------------------------------------------------------------------------------


class DeploySpark:
    def __init__(self, existing=None):
        self.existing = existing or {}
        self.statements = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.existing)

    def table(self, name):
        fields = [SimpleNamespace(name=n, dataType=SimpleNamespace(simpleString=lambda k=k: k)) for n, k in self.existing[name]]
        return SimpleNamespace(schema=SimpleNamespace(fields=fields))

    def sql(self, statement):
        self.statements.append(statement)


def test_deploy_creates_the_bronze_table_and_refuses_a_different_one():
    spark = DeploySpark()
    (record,) = deploy.deploy(spark, CONFIG)
    assert record["table"] == "lakehouse_uat.audit_lhuat.lineage_openlineage_event_s3_brz" and record["result"] == "created"
    assert spark.statements[0].startswith("CREATE TABLE lakehouse_uat.audit_lhuat.lineage_openlineage_event_s3_brz (`object_key` STRING, `product` STRING")
    assert "PARTITIONED BY (object_date) LOCATION 's3a://bucket-audit-uat/lakehouse_uat/audit_lhuat/lineage_openlineage_event_s3_brz'" in spark.statements[0]
    name = record["table"]
    good = [(n, k.lower()) for n, k in la.BRONZE_COLUMNS]
    assert deploy.deploy(DeploySpark({name: good}), CONFIG)[0]["result"] == "exists"
    with pytest.raises(ValueError, match="missing column copy_task string"):
        deploy.deploy(DeploySpark({name: good[:-1]}), CONFIG)


# --- Bronze -------------------------------------------------------------------------------


def test_bronze_expressions_cover_the_contract_in_order_and_parse_in_spark():
    expressions = bronze.column_expressions(CONFIG)
    assert [e.rsplit(" AS `", 1)[1].rstrip("`") for e in expressions] == [name for name, _ in la.BRONZE_COLUMNS]
    joined = "\n".join(expressions)
    assert "startswith(file_path, 's3a://lakehouse-lineage/')" in joined and "substring(file_path, 25)" in joined
    assert "'invalid_key'" in joined and "'invalid_event'" in joined and "get_json_object(payload, '$.run.runId')" in joined
    assert "collect" not in joined and "'bronze_ingestion'" in joined
    assert bronze.sql_text("a'b\\c") == "'a\\'b\\\\c'"


def test_bronze_names_its_source_and_checkpoint_and_refuses_a_bad_config():
    assert bronze.targets(CONFIG) == {
        "source": "s3a://lakehouse-lineage/*/*/*/*/*.json",
        "bronze": "lakehouse_uat.audit_lhuat.lineage_openlineage_event_s3_brz",
        "checkpoint": "s3ckpt://bucket-audit-uat/checkpoints/lineage/lineage_openlineage_event_s3_brz",
    }
    with pytest.raises(ValueError):
        bronze.targets(EnvironmentConfig(environment="uat", settings={**SETTINGS, "checkpoint_path": "s3a://x/"}))
    with pytest.raises(ValueError):
        bronze.targets(EnvironmentConfig(environment="uat", settings={**SETTINGS, "lineage_source": "s3a://lakehouse-lineage"}))


class StreamSpark:
    """Records the file stream and the Iceberg sink."""

    def __init__(self, tables=("lakehouse_uat.audit_lhuat.lineage_openlineage_event_s3_brz",)):
        self.calls, self.conf = [], SimpleNamespace(set=lambda k, v: self.calls.append(("conf", k, v)))
        self.catalog = SimpleNamespace(tableExists=lambda name: name in tables)
        self.readStream = self
        self.writeStream = self

    def __getattr__(self, name):
        def call(*args, **kwargs):
            self.calls.append((name, args))
            return self

        return call

    @property
    def recentProgress(self):
        return [{"numInputRows": 3}, {"numInputRows": 2}]


def test_bronze_streams_new_files_into_the_table_until_caught_up():
    spark = StreamSpark()
    record = bronze.process(spark, CONFIG)
    calls = [c for c in spark.calls if c[0] != "conf"]
    assert ("format", ("text",)) in calls and ("option", ("wholetext", "true")) in calls and ("option", ("maxFileAge", "31d")) in calls
    assert ("load", ("s3a://lakehouse-lineage/*/*/*/*/*.json",)) in calls and ("toTable", ("lakehouse_uat.audit_lhuat.lineage_openlineage_event_s3_brz",)) in calls
    assert ("option", ("checkpointLocation", "s3ckpt://bucket-audit-uat/checkpoints/lineage/lineage_openlineage_event_s3_brz")) in calls
    assert ("conf", "spark.sql.session.timeZone", "UTC") in spark.calls and record["files"] == 5  # Spark's progress metrics
    with pytest.raises(RuntimeError, match="lineage_deploy"):
        bronze.process(StreamSpark(tables=()), CONFIG)


# --- Silver -------------------------------------------------------------------------------


def test_the_run_merge_is_field_wise_and_keeps_partition_and_first_copy():
    sql = silver.merge_sql("c.n.lineage_run", "lineage_run_updates", la.RUN_TABLE)
    assert sql.startswith("MERGE INTO c.n.lineage_run t USING lineage_run_updates s ON t.`run_id` = s.`run_id` WHEN MATCHED THEN UPDATE SET ")
    assert "t.`started_at` = least(t.`started_at`, s.`started_at`)" in sql and "t.`ended_at` = greatest(t.`ended_at`, s.`ended_at`)" in sql
    assert "t.`application_id` = coalesce(t.`application_id`, s.`application_id`)" in sql
    assert "t.`state` = CASE WHEN (s.`state_rank` > t.`state_rank`" in sql
    assert "t.`event_date` =" not in sql and "t.`first_copied_at` =" not in sql and sql.endswith("WHEN NOT MATCHED THEN INSERT *")


def test_the_dataset_merge_prefers_newer_values_and_keeps_self_reference():
    sql = silver.merge_sql("c.n.lineage_dataset", "v", la.DATASET_TABLE)
    assert "ON t.`run_id` = s.`run_id` AND t.`direction` = s.`direction` AND t.`dataset_namespace` = s.`dataset_namespace` AND t.`dataset_name` = s.`dataset_name`" in sql
    newer = "(t.`event_time` IS NULL OR (s.`event_time` IS NOT NULL AND s.`event_time` > t.`event_time`))"
    assert f"t.`row_count` = CASE WHEN {newer} THEN coalesce(s.`row_count`, t.`row_count`) ELSE coalesce(t.`row_count`, s.`row_count`) END" in sql
    assert "t.`self_reference` = (coalesce(t.`self_reference`, false) OR coalesce(s.`self_reference`, false))" in sql
    assert "t.`event_date` =" not in sql and "t.`first_copied_at` =" not in sql


def test_columns_are_insert_only():
    assert silver.merge_sql("c.n.lineage_column", "v", la.COLUMN_TABLE).endswith("WHEN NOT MATCHED THEN INSERT *")
    assert "WHEN MATCHED" not in silver.merge_sql("c.n.lineage_column", "v", la.COLUMN_TABLE)


class SilverSession:
    def __init__(self):
        self.frames, self.statements = [], []

    def createDataFrame(self, rows, schema):
        self.frames.append((rows, schema))
        return SimpleNamespace(createOrReplaceTempView=lambda name: None)

    def sql(self, statement):
        self.statements.append(statement)


def bronze_row(event, **extra):
    return {**BRONZE, "payload": json.dumps(event), **extra}


class BatchSession:
    """Records the SQL a micro-batch runs; every query returns a frame that records its own calls."""

    def __init__(self):
        self.statements, self.views, self.udfs = [], [], []
        self.udf = SimpleNamespace(register=lambda name, function, kind: self.udfs.append(name))

    def sql(self, statement):
        self.statements.append(statement)
        return SimpleNamespace(
            createOrReplaceTempView=self.views.append,
            selectExpr=lambda *columns: SimpleNamespace(createOrReplaceTempView=self.views.append, columns=columns),
        )


def test_a_micro_batch_is_parsed_and_merged_in_spark_sql_without_counting():
    session = BatchSession()
    batch = SimpleNamespace(sparkSession=session, createOrReplaceTempView=session.views.append)
    silver.merge_batch(batch, CONFIG, la.RUN_TABLE, NOW)
    assert session.udfs == [la.REDACT_UDF] and session.views == ["lineage_batch", "lineage_events", "lineage_run_updates"]
    assert "from_json(payload" in session.statements[0] and session.statements[-1].startswith("MERGE INTO lakehouse_uat.audit_lhuat.lineage_run t USING lineage_run_updates s")
    text = Path(silver.__file__).read_text()
    assert ".count()" not in text and "toLocalIterator" not in text and "createDataFrame" not in text


def test_one_failing_table_doesnt_stop_the_others(monkeypatch):
    done = []

    def process_table(spark, config, table_name):
        if table_name == la.DATASET_TABLE:
            raise OSError("boom")
        done.append(table_name)
        return {"table": table_name}

    monkeypatch.setattr(silver, "process_table", process_table)
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda *a: None), catalog=SimpleNamespace(tableExists=lambda name: True))
    with pytest.raises(RuntimeError, match="lineage_dataset"):
        silver.process(spark, CONFIG)
    assert done == [la.RUN_TABLE, la.COLUMN_TABLE]


def test_silver_checkpoints_are_per_table():
    assert silver.targets(CONFIG, la.COLUMN_TABLE)["checkpoint"] == "s3ckpt://bucket-audit-uat/checkpoints/lineage/lineage_column"
    assert "PARTITIONED BY (event_date)" in silver.create_table_sql(CONFIG, la.RUN_TABLE)
