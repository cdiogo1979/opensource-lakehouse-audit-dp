"""The silver processing notebook (C3): names, DDL, insert-only merge, the enrichment UDF body and the micro-batch wiring (DataFrame semantics: tests/spark)."""

import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

import silver_processing as silver
from notebooks.common import audit_sql
from notebooks.common.audit_sql import SILVER_EVENT_COLUMNS, TABLE_ACCESS_COLUMNS
from notebooks.common.config_loader import EnvironmentConfig

SETTINGS = {"storage_path": "s3a://bucket-audit/", "catalog_name": "lakehouse", "database_name": "audit_lh", "checkpoint_path": "s3ckpt://bucket-audit/checkpoints"}
CONFIG = EnvironmentConfig(environment="prod", settings=SETTINGS)
LOADED = datetime(2026, 11, 25, 11, 20)


class FakeSession:
    """Records SQL and models insert-only MERGE over in-memory tables keyed like silver."""

    def __init__(self, bronze_exists=True):
        self.statements = []
        self.tables = {"lakehouse.audit_lh.starrocks_audit_event": {}, "lakehouse.audit_lh.starrocks_audit_table_access": {}}
        self.views = {}
        self.catalog = SimpleNamespace(tableExists=lambda name: bronze_exists)
        self.conf = SimpleNamespace(set=lambda key, value: self.statements.append(f"conf {key}={value}"))

    def createDataFrame(self, rows, schema):
        names = [part.split("`")[1] for part in schema.split(", ")]
        frame = SimpleNamespace(rows=[dict(zip(names, row)) for row in rows])
        frame.createOrReplaceTempView = lambda view: self.views.__setitem__(view, frame.rows)
        return frame

    def sql(self, statement):
        self.statements.append(statement)
        if statement.startswith("MERGE INTO "):
            target, view = statement.split()[2], statement.split()[5]
            keys = [part.split("`")[1] for part in statement.split(" ON ")[1].split(" WHEN ")[0].split(" AND ")]
            table = self.tables[target]
            for row in self.views[view]:
                table.setdefault(tuple(row[key] for key in keys), row)


def bronze_row(query_id, copied_hour, **payload):
    body = {
        "queryId": query_id,
        "timestamp": "2026-11-25 10:00:00",
        "user": "maria-owner",
        "db": "sales_lh",
        "catalog": "lakehouse",
        "state": "EOF",
        "stmt": "SELECT * FROM orders JOIN items ON 1 = 1",
    }
    body.update(payload)
    return {"query_id": query_id, "event_time": datetime(2026, 11, 25, 10), "payload": json.dumps(body), "copied_at": datetime(2026, 11, 25, copied_hour), "copy_task": "audit_copy_prod"}


def test_names_locations_and_checkpoint():
    assert silver.targets(CONFIG) == {
        "environment": "prod",
        "source": "lakehouse.audit_lh.starrocks_audit_event_fe_brz",
        "events": "lakehouse.audit_lh.starrocks_audit_event",
        "events_location": "s3a://bucket-audit/lakehouse/audit_lh/starrocks_audit_event",
        "table_access": "lakehouse.audit_lh.starrocks_audit_table_access",
        "table_access_location": "s3a://bucket-audit/lakehouse/audit_lh/starrocks_audit_table_access",
        "checkpoint": "s3ckpt://bucket-audit/checkpoints/starrocks/starrocks_audit_event",
    }


@pytest.mark.parametrize("value", [None, "", "s3a://bucket-audit/checkpoints", "s3ckpt://", 5])
def test_checkpoint_must_be_an_s3ckpt_path(value):
    with pytest.raises(ValueError, match="checkpoint_path"):
        silver.checkpoint_location(EnvironmentConfig(environment="prod", settings={**SETTINGS, "checkpoint_path": value}))


def test_silver_ddl_is_partitioned_by_event_date():
    sql = silver.create_table_sql(CONFIG, silver.EVENT_TABLE, SILVER_EVENT_COLUMNS)
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lakehouse.audit_lh.starrocks_audit_event (`event_key` STRING, ")
    assert "PARTITIONED BY (event_date)" in sql and "LOCATION 's3a://bucket-audit/lakehouse/audit_lh/starrocks_audit_event'" in sql
    session = FakeSession()
    silver.ensure_silver_tables(session, CONFIG)
    assert [s.split(" (")[0] for s in session.statements] == [
        "CREATE TABLE IF NOT EXISTS lakehouse.audit_lh.starrocks_audit_event",
        "CREATE TABLE IF NOT EXISTS lakehouse.audit_lh.starrocks_audit_table_access",
    ]


def test_merge_is_insert_only():
    sql = silver.merge_sql("c.d.t", "v", ("event_key", "event_date"))
    assert sql == "MERGE INTO c.d.t t USING v s ON t.`event_key` = s.`event_key` AND t.`event_date` = s.`event_date` WHEN NOT MATCHED THEN INSERT *"
    assert "UPDATE" not in sql and "DELETE" not in sql


def test_missing_bronze_stops_the_run():
    with pytest.raises(RuntimeError, match="run the starrocks_deploy workflow first"):
        silver.check_bronze(FakeSession(bronze_exists=False), CONFIG)


def test_the_silver_udf_returns_the_event_and_its_table_accesses():
    rows = audit_sql.silver_event_rows(bronze_row("q1", 11))
    assert list(rows["event"]) == [name for name, _ in SILVER_EVENT_COLUMNS]
    assert rows["event"]["event_key"] == "q1" and rows["event"]["first_copied_at"] == datetime(2026, 11, 25, 11)
    assert sorted(access["ref_table"] for access in rows["accesses"]) == ["items", "orders"]
    assert all(list(access) == [name for name, _ in TABLE_ACCESS_COLUMNS] for access in rows["accesses"])


def test_unparsed_rows_are_kept_with_their_payload():
    rows = audit_sql.silver_event_rows({"query_id": None, "event_time": datetime(2026, 11, 25), "payload": "garbage", "copied_at": datetime(2026, 11, 25), "copy_task": "t"})
    assert rows["event"]["event_type"] == "unparsed" and rows["event"]["payload"] == "garbage" and rows["accesses"] == []


def test_a_micro_batch_is_merged_into_both_tables_without_counting(monkeypatch):
    calls = []
    monkeypatch.setattr(silver, "apply_udf", lambda frame, names, function, kind: "enriched")
    monkeypatch.setattr(silver, "silver_frames", lambda enriched, loaded_at: ("events", "accesses"))
    monkeypatch.setattr(silver, "merge", lambda frame, view, statement: calls.append((frame, view)))
    silver.merge_batch(SimpleNamespace(select=lambda *names: "batch"), CONFIG, LOADED)
    assert calls == [("events", "starrocks_audit_event_updates"), ("accesses", "starrocks_audit_table_access_updates")]
    text = Path(silver.__file__).read_text()
    assert ".count()" not in text and "toLocalIterator" not in text and "createDataFrame" not in text and ".persist()" not in text


class FakeStream:
    """readStream ... start() chain that runs foreachBatch once over given rows."""

    def __init__(self, session, rows):
        self.session, self.rows, self.options = session, rows, {}

    def format(self, name):
        self.options["format"] = name
        return self

    def load(self, source):
        self.options["source"] = source
        return self

    @property
    def writeStream(self):
        return self

    def foreachBatch(self, function):
        self.function = function
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def trigger(self, **kwargs):
        self.options["trigger"] = kwargs
        return self

    def start(self):
        self.function(SimpleNamespace(sparkSession=self.session), 0)
        return SimpleNamespace(awaitTermination=lambda: None)


def test_process_streams_with_the_checkpoint_and_logs_counts(monkeypatch):
    monkeypatch.setattr(silver, "merge_batch", lambda batch, config, loaded_at: None)
    session = FakeSession()
    stream = FakeStream(session, [bronze_row("q1", 11)])
    session.readStream = stream
    record = silver.process(session, CONFIG)
    assert stream.options == {
        "format": "iceberg",
        # A reset deletes bronze; the stream skips that delete snapshot (ops/ops_reset_tables.py).
        "streaming-skip-delete-snapshots": "true",
        "source": "lakehouse.audit_lh.starrocks_audit_event_fe_brz",
        "checkpointLocation": "s3ckpt://bucket-audit/checkpoints/starrocks/starrocks_audit_event",
        "trigger": {"availableNow": True},
    }
    assert session.statements[0] == "conf spark.sql.session.timeZone=UTC"
    assert record["batches"] == 1
