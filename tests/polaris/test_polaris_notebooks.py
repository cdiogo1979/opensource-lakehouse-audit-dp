"""The polaris notebooks (C2–C4) with fakes for Spark and StarRocks: deploy, bronze pull, silver merge (PR-1 to PR-27)."""

import json
from pathlib import Path
from datetime import datetime
from types import SimpleNamespace

import pytest

from conftest import load_notebook
from notebooks.common import polaris_audit as pa
from notebooks.common.audit_sql import ddl_columns
from notebooks.common.config_loader import EnvironmentConfig

deploy = load_notebook("deploy/deploy_bronze_tables.py")
bronze = load_notebook("bronze/bronze_ingestion.py")
silver = load_notebook("silver/silver_processing.py")

SETTINGS = {
    "storage_path": "s3a://bucket-audit-uat/",
    "catalog_name": "lakehouse_uat",
    "database_name": "audit_lhuat",
    "checkpoint_path": "s3ckpt://bucket-audit-uat/checkpoints",
    "polaris_audit_source": "polaris_audit.audit_export",
}
CONFIG = EnvironmentConfig(environment="uat", settings=SETTINGS)
NOW = datetime(2026, 11, 26, 15, 50)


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


def test_deploy_creates_the_three_bronze_tables():
    spark = DeploySpark()
    records = deploy.deploy(spark, CONFIG)
    assert [record["table"] for record in records] == [f"lakehouse_uat.audit_lhuat.{s.bronze_table}" for s in pa.SOURCES]
    assert all(record["result"] == "created" for record in records)
    assert spark.statements[0].startswith("CREATE TABLE lakehouse_uat.audit_lhuat.polaris_catalog_event_pg_brz (`event_id` STRING, `event_time` TIMESTAMP, `payload` STRING")
    assert all("PARTITIONED BY (days(event_time))" in sql and "'format-version'='2'" in sql for sql in spark.statements)
    assert "LOCATION 's3a://bucket-audit-uat/lakehouse_uat/audit_lhuat/polaris_scan_report_pg_brz'" in spark.statements[1]


def test_deploy_leaves_a_matching_table_and_refuses_a_different_one():
    name = "lakehouse_uat.audit_lhuat.polaris_scan_report_pg_brz"
    good = [(n, k.lower()) for n, k in pa.bronze_columns(pa.SOURCES[1])]
    spark = DeploySpark({name: good})
    assert [r["result"] for r in deploy.deploy(spark, CONFIG)] == ["created", "exists", "created"]
    with pytest.raises(ValueError, match="missing column copy_task string"):
        deploy.deploy(DeploySpark({name: good[:-1]}), CONFIG)


# --- Bronze -------------------------------------------------------------------------------


class Cursor:
    def __init__(self, connection, view):
        self.connection, self.view = connection, view

    def execute(self, sql, parameters):
        self.connection.executed.append((sql, parameters))
        view = sql.split(" FROM ", 1)[1].split()[0]
        if view in self.connection.fail:
            raise RuntimeError("catalog unavailable")
        rows = self.connection.rows.get(view, [])
        self.description = [(name,) for name in (rows[0] if rows else {"x": 1})]
        self.pending = [tuple(row.values()) for row in rows]

    def fetchmany(self, size):
        batch, self.pending = self.pending[:size], self.pending[size:]
        return batch

    def close(self):
        self.connection.cursors_closed += 1


class Connection:
    def __init__(self, rows=None, fail=()):
        self.rows, self.fail, self.executed, self.closed, self.cursors_closed = rows or {}, set(fail), [], False, 0

    def cursor(self):
        return Cursor(self, None)

    def close(self):
        self.closed = True


class BronzeSpark:
    def __init__(self, watermarks=None, missing=()):
        self.watermarks, self.missing = watermarks or {}, set(missing)
        self.appended = []
        self.catalog = SimpleNamespace(tableExists=lambda name: name.rsplit(".", 1)[1] not in self.missing)
        self.conf = SimpleNamespace(set=lambda key, value: None)

    def sql(self, statement):
        table = statement.rsplit(" ", 1)[1].rsplit(".", 1)[1]
        return SimpleNamespace(collect=lambda: [{"watermark": self.watermarks.get(table)}])

    def createDataFrame(self, rows, schema):
        spark = self

        class Writer:
            def __init__(self, table):
                self.table = table

            def append(self):
                spark.appended.append((self.table, rows, schema))

        return SimpleNamespace(writeTo=Writer)


def view(name):
    return f"polaris_audit.audit_export.{name}"


def event(index, ms):
    return {"event_id": f"e{index}", "event_type": "AFTER_LOAD_TABLE", "timestamp_ms": ms, "principal_name": "srv-audit-writer"}


def test_task_arguments():
    assert bronze.TASK_ARGS_DEFINITION == {"lookback_minutes": {"default": "30"}}
    assert bronze.check_arguments({"lookback_minutes": "43200"}) == 43200
    for bad in ("43201", "-1", "1.5", "", None, "030"):
        with pytest.raises(ValueError, match="lookback_minutes"):
            bronze.check_arguments({"lookback_minutes": bad})


def test_the_first_run_reads_every_row_and_later_runs_start_at_the_watermark_minus_the_lookback():
    assert bronze.pull_query(view("polaris_events"), None) == ("SELECT * FROM polaris_audit.audit_export.polaris_events ORDER BY timestamp_ms", ())
    assert bronze.pull_query(view("polaris_events"), 1795705200000) == ("SELECT * FROM polaris_audit.audit_export.polaris_events WHERE timestamp_ms >= %s ORDER BY timestamp_ms", (1795705200000,))
    spark = BronzeSpark({"polaris_catalog_event_pg_brz": datetime(2026, 11, 26, 15, 30)})
    connection = Connection({view("polaris_events"): [event(1, 1795705200000), {"event_id": None, "timestamp_ms": 1}]})
    record = bronze.process(spark, CONFIG, 30, connect=lambda: connection)
    sql, parameters = connection.executed[0]
    assert "polaris_events WHERE timestamp_ms >= %s" in sql and parameters == (pa.utc_to_ms(datetime(2026, 11, 26, 15, 0)),)
    assert [call[1] for call in connection.executed[1:]] == [(), ()]  # empty scan and commit bronze: everything
    events = record["sources"][0]
    assert (events["rows"], events["skipped"], events["since"]) == (1, 1, "2026-11-26T15:00:00")
    table, rows, schema = spark.appended[0]
    assert table == "lakehouse_uat.audit_lhuat.polaris_catalog_event_pg_brz" and schema == ddl_columns(pa.bronze_columns(pa.SOURCES[0]))
    assert rows[0][0] == "e1" and rows[0][4] == "bronze_ingestion" and json.loads(rows[0][2])["principal_name"] == "srv-audit-writer"
    assert connection.closed and connection.cursors_closed == 3


def test_rows_are_appended_in_chunks():
    spark = BronzeSpark()
    connection = Connection({view("polaris_scan_reports"): [{"report_id": f"s{i}", "timestamp_ms": 1795705200000 + i} for i in range(5)]})
    counts = bronze.ingest_source(spark, CONFIG, connection, pa.SOURCES[1], 30, NOW, size=2)
    assert (counts["rows"], counts["chunks"]) == (5, 3) and [len(rows) for _, rows, _ in spark.appended] == [2, 2, 1]


def test_a_failing_source_does_not_stop_the_others_but_fails_the_run(caplog):
    spark = BronzeSpark(missing={"polaris_commit_report_pg_brz"})
    connection = Connection({view("polaris_scan_reports"): [{"report_id": "s1", "timestamp_ms": 1795705200000}]}, fail={view("polaris_events")})
    with pytest.raises(RuntimeError, match="bronze ingestion failed for: catalog_event, commit_report"):
        bronze.process(spark, CONFIG, 30, connect=lambda: connection)
    assert [table for table, _, _ in spark.appended] == ["lakehouse_uat.audit_lhuat.polaris_scan_report_pg_brz"]
    assert connection.closed
    assert "catalog unavailable" not in caplog.text  # only the error type is logged


# --- Silver -------------------------------------------------------------------------------


class SilverSession:
    def __init__(self):
        self.frames, self.statements = [], []

    def createDataFrame(self, rows, schema):
        frames = self.frames
        return SimpleNamespace(createOrReplaceTempView=lambda name: frames.append((name, rows, schema)))

    def sql(self, statement):
        self.statements.append(statement)


def bronze_row(source, identifier, copied_at, payload):
    return {source.id_column: identifier, "event_time": datetime(2026, 11, 26, 15), "payload": json.dumps(payload), "copied_at": copied_at, "copy_task": "bronze_ingestion"}


def test_the_silver_udf_enriches_a_row_and_the_merge_is_insert_only():
    source = pa.SOURCES[0]
    row = pa.silver_row(source.name, bronze_row(source, "e1", datetime(2026, 11, 26, 15, 55), {"event_type": "AFTER_LOAD_TABLE"}))
    assert row["event_id"] == "e1" and row["first_copied_at"] == datetime(2026, 11, 26, 15, 55)
    assert silver.merge_sql("lakehouse_uat.audit_lhuat.polaris_catalog_event", "polaris_catalog_event_updates", pa.SILVER_KEY_COLUMNS["catalog_event"]) == (
        "MERGE INTO lakehouse_uat.audit_lhuat.polaris_catalog_event t USING polaris_catalog_event_updates s "
        "ON t.`event_id` = s.`event_id` AND t.`event_date` = s.`event_date` WHEN NOT MATCHED THEN INSERT *"
    )


def test_a_micro_batch_is_merged_without_counting_or_collecting(monkeypatch):
    calls = []
    monkeypatch.setattr(silver, "silver_frame", lambda batch, source, loaded_at: "frame")
    monkeypatch.setattr(silver, "merge", lambda frame, view, statement: calls.append((frame, view)))
    silver.merge_batch(object(), CONFIG, pa.SOURCES[1], NOW)
    assert calls == [("frame", "polaris_scan_report_updates")]
    source_text = Path(silver.__file__).read_text()
    assert ".count()" not in source_text and "toLocalIterator" not in source_text and "createDataFrame" not in source_text


def test_silver_tables_checkpoints_and_missing_bronze():
    assert silver.checkpoint_location(CONFIG, pa.SOURCES[2]) == "s3ckpt://bucket-audit-uat/checkpoints/polaris/polaris_commit_report"
    sql = silver.create_table_sql(CONFIG, pa.SOURCES[1])
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lakehouse_uat.audit_lhuat.polaris_scan_report (`report_id` STRING") and "`projected_fields` ARRAY<STRING>" in sql
    assert "PARTITIONED BY (event_date)" in sql
    with pytest.raises(ValueError, match="checkpoint_path"):
        silver.checkpoint_location(EnvironmentConfig(environment="uat", settings={**SETTINGS, "checkpoint_path": "s3a://x"}), pa.SOURCES[0])
    spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: False))
    with pytest.raises(RuntimeError, match="run the polaris_deploy workflow first"):
        silver.check_bronze(spark, CONFIG, pa.SOURCES[0])


def test_silver_runs_every_source_and_fails_at_the_end(monkeypatch):
    done = []

    def fake(spark, config, source):
        if source.name == "scan_report":
            raise RuntimeError("boom")
        done.append(source.name)
        return {"source": source.name}

    monkeypatch.setattr(silver, "process_source", fake)
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda key, value: None))
    with pytest.raises(RuntimeError, match="silver processing failed for: scan_report"):
        silver.process(spark, CONFIG)
    assert done == ["catalog_event", "commit_report"]
