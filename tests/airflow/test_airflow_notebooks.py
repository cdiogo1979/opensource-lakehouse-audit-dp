"""The airflow notebooks (C2–C4) with fakes for Spark and StarRocks: deploy, bronze pull, silver upsert and insert (AR-1 to AR-17)."""

import json
from datetime import datetime
from types import SimpleNamespace

import pytest

from airflow_testing import load_notebook
from notebooks.common import airflow_audit as aa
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
    "airflow_audit_source": "airflow_audit.audit_export",
}
CONFIG = EnvironmentConfig(environment="uat", settings=SETTINGS)
NOW = datetime(2026, 11, 30, 14, 35)


def test_the_notebooks_load_the_airflow_module_not_polaris():
    for notebook in (deploy, bronze, silver):
        assert notebook.SOURCES is aa.SOURCES
        assert notebook.__name__.startswith("airflow_")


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


def test_deploy_creates_the_four_bronze_tables_and_refuses_a_different_one():
    spark = DeploySpark()
    records = deploy.deploy(spark, CONFIG)
    assert [r["table"].rsplit(".", 1)[1] for r in records] == ["airflow_dag_run_db_brz", "airflow_task_instance_db_brz", "airflow_task_history_db_brz", "airflow_log_db_brz"]
    assert spark.statements[2].startswith("CREATE TABLE lakehouse_uat.audit_lhuat.airflow_task_history_db_brz (`task_instance_id` STRING, `event_time` TIMESTAMP")
    assert all("PARTITIONED BY (days(event_time))" in sql for sql in spark.statements)
    name = "lakehouse_uat.audit_lhuat.airflow_log_db_brz"
    good = [(n, k.lower()) for n, k in aa.bronze_columns(aa.SOURCES[3])]
    assert [r["result"] for r in deploy.deploy(DeploySpark({name: good}), CONFIG)] == ["created", "created", "created", "exists"]
    with pytest.raises(ValueError, match="missing column copy_task string"):
        deploy.deploy(DeploySpark({name: good[:-1]}), CONFIG)


# --- Bronze -------------------------------------------------------------------------------


class Cursor:
    def __init__(self, connection):
        self.connection = connection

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
        pass


class Connection:
    def __init__(self, rows=None, fail=()):
        self.rows, self.fail, self.executed, self.closed = rows or {}, set(fail), [], False

    def cursor(self):
        return Cursor(self)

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
    return f"airflow_audit.audit_export.{name}"


def test_each_source_is_pulled_by_its_own_change_column_from_its_watermark_minus_the_lookback():
    assert bronze.pull_query(view("airflow_log"), "dttm_ms", None) == ("SELECT * FROM airflow_audit.audit_export.airflow_log ORDER BY dttm_ms", ())
    assert bronze.pull_query(view("airflow_dag_runs"), "updated_at_ms", 5) == ("SELECT * FROM airflow_audit.audit_export.airflow_dag_runs WHERE updated_at_ms >= %s ORDER BY updated_at_ms", (5,))
    spark = BronzeSpark({"airflow_dag_run_db_brz": datetime(2026, 11, 30, 13, 30)})
    rows = {
        view("airflow_dag_runs"): [{"id": 274, "state": "running", "updated_at_ms": 1796044806522}, {"id": 274, "state": "failed", "updated_at_ms": 1796044807000}, {"id": None, "updated_at_ms": 1}]
    }
    connection = Connection(rows)
    record = bronze.process(spark, CONFIG, 30, connect=lambda: connection)
    sql, parameters = connection.executed[0]
    assert "airflow_dag_runs WHERE updated_at_ms >= %s" in sql and parameters == (aa.utc_to_ms(datetime(2026, 11, 30, 13, 0)),)
    assert [call[1] for call in connection.executed[1:]] == [(), (), ()]
    runs = record["sources"][0]
    assert (runs["rows"], runs["skipped"]) == (2, 1)
    table, appended, schema = spark.appended[0]
    assert table == "lakehouse_uat.audit_lhuat.airflow_dag_run_db_brz" and schema == ddl_columns(aa.bronze_columns(aa.SOURCES[0]))
    assert [json.loads(row[2])["state"] for row in appended] == ["running", "failed"]  # bronze keeps every version (AR-5)
    assert connection.closed


def test_a_failing_source_does_not_stop_the_others_but_fails_the_run():
    spark = BronzeSpark(missing={"airflow_task_history_db_brz"})
    connection = Connection({view("airflow_log"): [{"id": 1, "dttm_ms": 1796044806522}]}, fail={view("airflow_dag_runs")})
    with pytest.raises(RuntimeError, match="bronze ingestion failed for: dag_run, task_history"):
        bronze.process(spark, CONFIG, 30, connect=lambda: connection)
    assert [table.rsplit(".", 1)[1] for table, _, _ in spark.appended] == ["airflow_log_db_brz"]
    assert connection.closed


def test_a_missing_bronze_table_names_the_airflow_deploy():
    spark = BronzeSpark(missing={"airflow_dag_run_db_brz"})
    with pytest.raises(RuntimeError, match="run the airflow_deploy workflow first"):
        bronze.bronze_watermark(spark, CONFIG, aa.SOURCES[0])


# --- Silver -------------------------------------------------------------------------------


class SilverSession:
    def __init__(self):
        self.frames, self.statements = [], []

    def createDataFrame(self, rows, schema):
        frames = self.frames
        return SimpleNamespace(createOrReplaceTempView=lambda name: frames.append((name, rows, schema)))

    def sql(self, statement):
        self.statements.append(statement)


def bronze_row(source, identifier, payload, copied_at=NOW):
    return {source.id_column: identifier, "event_time": datetime(2026, 11, 30, 13), "payload": json.dumps(payload), "copied_at": copied_at, "copy_task": "bronze_ingestion"}


def as_dicts(frame, table):
    names = [name for name, _ in aa.SILVER_COLUMNS[table]]
    return [dict(zip(names, values)) for values in frame[1]]


def test_runs_keep_the_latest_version_and_merge_as_an_upsert():
    source = aa.SOURCES[0]
    base = {"id": 274, "dag_id": "audit-main-starrocks_audit", "run_id": "r", "run_after": "2026-11-30 13:20:00"}
    rows = [
        bronze_row(source, "274", {**base, "state": "failed", "updated_at": "2026-11-30 13:20:06"}),
        bronze_row(source, "274", {**base, "state": "running", "updated_at": "2026-11-30 13:20:01"}),
        bronze_row(source, "9", {"id": 9}),  # no run_after or other date, but event_time gives a date
        bronze_row(source, "x", {"id": None}),  # no id at all: skipped
    ]
    rows[3]["payload"] = json.dumps({"id": None})
    rows[3][source.id_column] = "not-a-number"
    session, counts = SilverSession(), {"rows_read": 0, "rows_merged": 0, "rows_skipped": 0}
    silver.merge_batch_rows(session, CONFIG, source, rows, counts, NOW)
    assert counts == {"rows_read": 4, "rows_merged": 2, "rows_skipped": 1}
    merged = as_dicts(session.frames[0], "airflow_dag_run")
    assert [(r["dag_run_id"], r["state"]) for r in merged] == [(274, "failed"), (9, None)] and merged[0]["loaded_at"] == NOW
    statement = session.statements[0]
    assert statement.startswith(
        "MERGE INTO lakehouse_uat.audit_lhuat.airflow_dag_run t USING dag_run_updates s ON t.`dag_run_id` = s.`dag_run_id` "
        "WHEN MATCHED AND (t.`updated_at` IS NULL OR s.`updated_at` > t.`updated_at`) THEN UPDATE SET "
    )
    assert statement.endswith(" WHEN NOT MATCHED THEN INSERT *")
    assignments = statement.split("UPDATE SET ", 1)[1].split(" WHEN NOT MATCHED", 1)[0]
    assert "t.`state` = s.`state`" in assignments and "t.`loaded_at` = s.`loaded_at`" in assignments
    assert "`event_date`" not in assignments and "`first_copied_at`" not in assignments and "t.`dag_run_id` =" not in assignments


def test_attempts_from_both_task_sources_merge_on_the_natural_key():
    for source in (aa.SOURCES[1], aa.SOURCES[2]):
        session = SilverSession()
        payload = {"dag_id": "a-main-w", "run_id": "r", "task_id": "t", "map_index": -1, "try_number": 1, "updated_at": "2026-11-30 13:00:00", "id": "u", "task_instance_id": "u"}
        silver.merge_chunk(session, CONFIG, source, [bronze_row(source, "u", payload)], NOW)
        assert session.statements[0].startswith(
            f"MERGE INTO lakehouse_uat.audit_lhuat.airflow_task_attempt t USING {source.name}_updates s ON "
            "t.`dag_id` = s.`dag_id` AND t.`run_id` = s.`run_id` AND t.`task_id` = s.`task_id` AND t.`map_index` = s.`map_index` AND t.`try_number` = s.`try_number` WHEN MATCHED"
        )


def test_the_audit_log_is_insert_only():
    source = aa.SOURCES[3]
    session = SilverSession()
    rows = [bronze_row(source, "1", {"id": 1, "dttm": "2026-11-30 12:00:00", "event": "cli_check"}), bronze_row(source, "1", {"id": 1, "dttm": "2026-11-30 12:00:00", "event": "cli_check"})]
    merged, skipped = silver.merge_chunk(session, CONFIG, source, rows, NOW)
    assert (merged, skipped) == (1, 0)
    assert session.statements == ["MERGE INTO lakehouse_uat.audit_lhuat.airflow_audit_log t USING audit_log_updates s ON t.`log_id` = s.`log_id` WHEN NOT MATCHED THEN INSERT *"]


def test_silver_tables_and_checkpoints_per_source():
    assert [silver.checkpoint_location(CONFIG, s) for s in aa.SOURCES] == [f"s3ckpt://bucket-audit-uat/checkpoints/airflow/{s.name}" for s in aa.SOURCES]
    sql = silver.create_table_sql(CONFIG, "airflow_dag_run")
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lakehouse_uat.audit_lhuat.airflow_dag_run (`dag_run_id` BIGINT") and "`conf_argument_names` ARRAY<STRING>" in sql
    assert "PARTITIONED BY (event_date)" in sql and "LOCATION 's3a://bucket-audit-uat/lakehouse_uat/audit_lhuat/airflow_dag_run'" in sql
    with pytest.raises(ValueError, match="checkpoint_path"):
        silver.checkpoint_location(EnvironmentConfig(environment="uat", settings={**SETTINGS, "checkpoint_path": "s3a://x"}), aa.SOURCES[0])
    spark = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: False))
    with pytest.raises(RuntimeError, match="run the airflow_deploy workflow first"):
        silver.check_bronze(spark, CONFIG, aa.SOURCES[0])


def test_silver_runs_every_source_and_fails_at_the_end(monkeypatch):
    done = []

    def fake(spark, config, source):
        if source.name == "task_instance":
            raise RuntimeError("boom")
        done.append(source.name)
        return {"source": source.name}

    monkeypatch.setattr(silver, "process_source", fake)
    spark = SimpleNamespace(conf=SimpleNamespace(set=lambda key, value: None))
    with pytest.raises(RuntimeError, match="silver processing failed for: task_instance"):
        silver.process(spark, CONFIG)
    assert done == ["dag_run", "task_history", "audit_log"]
