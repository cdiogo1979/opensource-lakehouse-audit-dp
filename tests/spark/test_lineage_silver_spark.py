"""The lineage silver SQL on real DataFrames (LR-6 to LR-21; P-2, P-4, P-6)."""

import json
import random
from datetime import datetime

import pytest

from lineage_events import APP_RUN, BRONZE, ROOT_RUN, action_event, app_event, lineage, table
from notebooks.common import lineage_audit as la

BRONZE_COLUMNS = "object_date DATE, product STRING, environment STRING, root_run_id STRING, payload STRING, parse_error STRING, copied_at TIMESTAMP, copy_task STRING"


def bronze(event, **extra):
    row = {**BRONZE, "payload": event if isinstance(event, str) else json.dumps(event), **extra}
    return (row["object_date"], row["product"], row["environment"], row["root_run_id"], row["payload"], row["parse_error"], row["copied_at"], row["copy_task"])


def silver(spark, table, rows):
    spark.udf.register(la.REDACT_UDF, la.redact_sql, "string")
    spark.createDataFrame(rows, BRONZE_COLUMNS).createOrReplaceTempView("lineage_batch")
    spark.sql(la.events_sql("lineage_batch", la.SILVER_SCHEMA[table])).createOrReplaceTempView("lineage_events")
    return [row.asDict() for row in spark.sql(la.SILVER_SQL[table]("lineage_events")).collect()]


def test_an_application_start_gives_the_airflow_root_and_the_spark_application(spark):
    (row,) = silver(spark, la.RUN_TABLE, [bronze(app_event())])
    assert row["run_id"] == APP_RUN and row["run_level"] == "application" and (row["root_dag_id"], row["root_task_id"]) == ("default-uat-tpch_medallion", "submit_tpch_region_load")
    assert (row["application_id"], row["app_name"], row["spark_user"]) == ("local-1796210597000", "uat_silver_processing", "spark")
    assert (row["state"], row["state_rank"], row["started_at"], row["ended_at"]) == ("START", 1, datetime(2026, 12, 2, 11, 23, 18, 44000), None)
    assert (row["event_date"], row["product"], row["environment"], row["root_run_id"]) == (BRONZE["object_date"], "default", "uat", ROOT_RUN)


def test_an_action_has_its_application_as_parent_and_its_sql_redacted(spark):
    sql = "MERGE INTO t USING s ON t.k = s.k; CREATE TABLE c OPTIONS (password = 'hunter2')"
    (row,) = silver(spark, la.RUN_TABLE, [bronze(action_event(sql=sql))])
    assert row["run_level"] == "action" and row["parent_run_id"] == APP_RUN and row["root_task_id"] == "submit_tpch_region_load"
    assert "hunter2" not in row["sql"] and "'***'" in row["sql"]


def test_jupyter_runs_have_no_airflow_root(spark):
    event = app_event()
    del event["run"]["facets"]["parent"]
    (row,) = silver(spark, la.RUN_TABLE, [bronze(event, environment="dev")])
    assert row["root_dag_id"] is None and row["root_task_id"] is None and row["parent_run_id"] is None


def test_a_run_keeps_the_earliest_start_the_latest_end_and_the_final_state_in_any_order(spark):
    events = [action_event("START", "2026-12-02T11:23:22.636Z"), action_event("RUNNING", "2026-12-02T11:23:26.55Z"), action_event("COMPLETE", "2026-12-02T11:23:27.132Z")]
    results = []
    for seed in range(3):
        rows = [bronze(e) for e in events + events[:2]]
        random.Random(seed).shuffle(rows)
        (row,) = silver(spark, la.RUN_TABLE, rows)
        results.append(row)
    assert results[0] == results[1] == results[2]
    assert (results[0]["state"], results[0]["started_at"], results[0]["ended_at"]) == ("COMPLETE", datetime(2026, 12, 2, 11, 23, 22, 636000), datetime(2026, 12, 2, 11, 23, 27, 132000))
    assert results[0]["duration_seconds"] == pytest.approx(4.496)


def test_a_run_never_loses_a_known_value_and_two_fraction_digits_still_give_a_state(spark):
    later = app_event("COMPLETE", "2026-12-02T11:35:47.12Z")
    del later["run"]["facets"]["spark_applicationDetails"]
    (row,) = silver(spark, la.RUN_TABLE, [bronze(app_event()), bronze(later)])
    assert row["application_id"] == "local-1796210597000" and (row["state"], row["ended_at"]) == ("COMPLETE", datetime(2026, 12, 2, 11, 35, 47, 120000))


def test_datasets_resolve_names_statistics_and_self_references(spark):
    source, target = table("tpch_region_db_brz"), table("tpch_region", outputFacets={"outputStatistics": {"rowCount": 5, "size": 1907, "fileCount": 1}})
    rows = {r["direction"] + ":" + r["table_name"]: r for r in silver(spark, la.DATASET_TABLE, [bronze(action_event(inputs=[source, target], outputs=[target]))])}
    out = rows["output:tpch_region"]
    assert (out["catalog"], out["namespace"], out["row_count"], out["size_bytes"], out["file_count"], out["snapshot_id"]) == ("lakehouse_uat", "default_lhuat", 5, 1907, 1, "1225842238618567661")
    assert out["field_names"] == "r_regionkey,r_name" and not rows["input:tpch_region_db_brz"]["self_reference"] and rows["input:tpch_region"]["self_reference"]


def test_resolution_falls_back_to_the_storage_name(spark):
    dataset = table("orders")
    del dataset["facets"]["symlinks"]
    path_only = {"namespace": "file", "name": "/tmp/x"}
    rows = {r["dataset_name"]: r for r in silver(spark, la.DATASET_TABLE, [bronze(action_event(outputs=[dataset, path_only]))])}
    assert (rows[dataset["name"]]["catalog"], rows[dataset["name"]]["namespace"], rows[dataset["name"]]["table_name"]) == ("lakehouse_uat", "default_lhuat", "orders")
    assert rows["/tmp/x"]["table_name"] is None


def test_a_newer_event_without_values_never_blanks_known_ones(spark):
    done = action_event("COMPLETE", "2026-12-02T11:00:01Z", outputs=[table("t", outputFacets={"outputStatistics": {"rowCount": 7}})])
    late = action_event("RUNNING", "2026-12-02T11:00:02Z", outputs=[table("t")])
    (row,) = silver(spark, la.DATASET_TABLE, [bronze(late), bronze(done)])
    assert row["row_count"] == 7 and row["snapshot_id"] == "1225842238618567661"


def test_column_lineage_rows_per_field_and_transformation(spark):
    source, target = table("tpch_region_db_brz"), table("tpch_region")
    target["facets"]["columnLineage"] = lineage(("r_name", source, "r_name"), ("r_regionkey", source, "r_regionkey"), ("r_regionkey", source, "r_name"))
    rows = silver(spark, la.COLUMN_TABLE, [bronze(action_event(inputs=[source], outputs=[target]))])
    assert sorted((r["output_field"], r["input_field"]) for r in rows) == [("r_name", "r_name"), ("r_regionkey", "r_name"), ("r_regionkey", "r_regionkey")]
    assert {(r["input_table"], r["output_table"], r["transformation_type"], r["transformation_subtype"], r["masking"], r["self_reference"]) for r in rows} == {
        ("tpch_region_db_brz", "tpch_region", "DIRECT", "IDENTITY", False, False)
    }
    assert all(r[k] is not None for r in rows for k in la.SILVER_KEY_COLUMNS[la.COLUMN_TABLE])


def test_columns_without_transformation_and_unlisted_inputs(spark):
    target = table("b")
    target["facets"]["columnLineage"] = lineage(("x", table("a", warehouse="lakehouse"), "y"), transformations=[])
    (row,) = silver(spark, la.COLUMN_TABLE, [bronze(action_event(inputs=[], outputs=[target]))])
    assert (row["transformation_type"], row["transformation_subtype"]) == ("", "")
    assert (row["input_catalog"], row["input_table_namespace"], row["input_table"]) == ("lakehouse", "default_lhuat", "a")


def test_parse_errors_bad_json_and_events_without_a_run_are_skipped(spark):
    rows = silver(spark, la.RUN_TABLE, [bronze(app_event(), parse_error="invalid_event"), bronze("{"), bronze({"eventType": "START"}), bronze('{"run": 5}'), bronze(app_event())])
    assert len(rows) == 1
