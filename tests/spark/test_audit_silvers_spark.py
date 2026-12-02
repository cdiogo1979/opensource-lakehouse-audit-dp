"""The starrocks, polaris and airflow silver DataFrames equal their Python reference (the UDF bodies)."""

import json
from datetime import datetime

from conftest import load_notebook
from notebooks.common import airflow_audit as aa
from notebooks.common import audit_sql
from notebooks.common import polaris_audit as pa
from notebooks.common.audit_sql import BRONZE_COLUMNS, ddl_columns

NOW = datetime(2026, 12, 2, 12, 5)


def frame(spark, columns, rows):
    return spark.createDataFrame([tuple(row[name] for name, _ in columns) for row in rows], ddl_columns(columns))


def as_set(rows):
    return {json.dumps(row, sort_keys=True, default=str) for row in rows}


def test_polaris_keeps_the_first_copy_per_id(spark):
    silver = load_notebook("polaris", "silver/silver_processing.py")
    source = pa.SOURCES[0]
    rows = [
        {source.id_column: "e1", "event_time": datetime(2026, 11, 26, 15), "payload": json.dumps({"event_type": "AFTER_LOAD_TABLE"}), "copied_at": datetime(2026, 11, 26, 16), "copy_task": "b"},
        {source.id_column: "e1", "event_time": datetime(2026, 11, 26, 15), "payload": json.dumps({"event_type": "AFTER_LOAD_TABLE"}), "copied_at": datetime(2026, 11, 26, 15, 55), "copy_task": "b"},
        {source.id_column: "e2", "event_time": datetime(2026, 11, 26, 15), "payload": "{}", "copied_at": NOW, "copy_task": "b"},
    ]
    result = [r.asDict() for r in silver.silver_frame(frame(spark, pa.bronze_columns(source), rows), source, NOW).collect()]
    assert sorted((r["event_id"], r["first_copied_at"]) for r in result) == [("e1", datetime(2026, 11, 26, 15, 55)), ("e2", NOW)]
    expected = [{**pa.silver_row(source.name, row), "loaded_at": NOW} for row in rows[1:]]
    assert as_set(result) == as_set([{k: e.get(k) for k, _ in pa.SILVER_COLUMNS[source.name]} for e in expected])


def test_airflow_keeps_the_latest_run_version_and_drops_rows_without_key(spark):
    silver = load_notebook("airflow", "silver/silver_processing.py")
    source = aa.SOURCES[0]
    base = {"id": 274, "dag_id": "audit-main-starrocks_audit", "run_id": "r", "run_after": "2026-11-30 13:20:00"}

    def row(identifier, payload, copied):
        return {source.id_column: identifier, "event_time": datetime(2026, 11, 30, 13, 20), "payload": json.dumps(payload), "copied_at": copied, "copy_task": "b"}

    rows = [
        row("274", {**base, "state": "failed", "updated_at": "2026-11-30 13:20:06"}, datetime(2026, 11, 30, 13, 35)),
        row("274", {**base, "state": "running", "updated_at": "2026-11-30 13:20:01"}, datetime(2026, 11, 30, 13, 30)),
        row("not-a-number", {"id": None}, NOW),
    ]
    result = [r.asDict() for r in silver.silver_frame(frame(spark, aa.bronze_columns(source), rows), source, NOW).collect()]
    assert [(r["dag_run_id"], r["state"], r["loaded_at"]) for r in result] == [(274, "failed", NOW)]


def test_starrocks_events_and_table_accesses_equal_the_python_rules(spark):
    silver = load_notebook("starrocks", "silver/silver_processing.py")
    body = {"timestamp": "2026-11-25 10:00:00", "user": "maria-owner", "db": "sales_lh", "catalog": "lakehouse", "state": "EOF", "stmt": "SELECT * FROM orders JOIN items ON 1 = 1"}

    def row(query_id, hour, **extra):
        return {
            "query_id": query_id,
            "event_time": datetime(2026, 11, 25, 10),
            "payload": json.dumps({**body, "queryId": query_id, **extra}),
            "copied_at": datetime(2026, 11, 25, hour),
            "copy_task": "b",
        }

    rows = [row("q1", 11), row("q2", 11), row("q1", 10), {"query_id": None, "event_time": datetime(2026, 11, 25), "payload": "garbage", "copied_at": datetime(2026, 11, 25), "copy_task": "t"}]
    names = [name for name, _ in BRONZE_COLUMNS]
    enriched = silver.apply_udf(frame(spark, BRONZE_COLUMNS, rows).select(*names), names, audit_sql.silver_event_rows, silver.UDF_TYPE)
    events, accesses = (f.collect() for f in silver.silver_frames(enriched, NOW))
    assert sorted((e["event_key"], e["first_copied_at"].hour) for e in events if e["event_key"] in ("q1", "q2")) == [("q1", 10), ("q2", 11)]
    assert [e["event_type"] for e in events if e["payload"] == "garbage"] == ["unparsed"]
    assert sorted((a["event_key"], a["ref_table"]) for a in accesses) == [("q1", "items"), ("q1", "orders"), ("q2", "items"), ("q2", "orders")]
    reference = audit_sql.silver_event_rows(rows[2])["event"]
    (q1,) = [e.asDict() for e in events if e["event_key"] == "q1"]
    assert {k: v for k, v in q1.items() if k != "loaded_at"} == {k: v for k, v in reference.items() if k != "loaded_at"} and q1["loaded_at"] == NOW
