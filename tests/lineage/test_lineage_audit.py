"""The lineage audit module (L1) without Spark: source, object keys, redaction and the silver SQL's shape.

What the silver SQL computes is tested on real DataFrames in ``tests/spark/test_lineage_silver_spark.py``
(run in the Spark runtime image by ``scripts/verify/spark-tests.sh``).
"""

import re
from datetime import date

import pytest
from hypothesis import given, settings, strategies as st

from lineage_events import KEY, ROOT_RUN
from notebooks.common import lineage_audit as la

uuids = st.uuids().map(str)
names = st.from_regex(r"[a-z0-9][a-z0-9-]{0,12}", fullmatch=True)


def test_the_source_path_is_the_configured_bucket_with_the_layout_glob():
    assert la.source_path({}) == "s3a://lakehouse-lineage/*/*/*/*/*.json"
    assert la.source_path({"lineage_source": "s3a://other-bucket/"}) == "s3a://other-bucket/*/*/*/*/*.json"
    for bad in ("s3a://lakehouse-lineage", "s3://lakehouse-lineage/", "s3a://Bad/", "s3a://x/../", 5, "s3a://lakehouse-lineage/sub/"):
        with pytest.raises(ValueError):
            la.source_path({"lineage_source": bad})


def test_an_object_key_gives_product_environment_day_and_root_run():
    assert la.parse_object_key(KEY) == {"product": "default", "environment": "uat", "object_date": date(2026, 12, 2), "root_run_id": ROOT_RUN}
    for bad in (None, "", KEY.replace("2026-12-02", "2026-13-02"), KEY.replace(".json", ".txt"), "x/" + KEY, KEY.replace("default/", "Default/"), KEY.replace(ROOT_RUN, "run")):
        assert la.parse_object_key(bad) is None


@settings(derandomize=True, max_examples=200)
@given(names, names, st.dates(date(2000, 1, 1), date(2099, 12, 31)), uuids, st.integers(0, 10**13), st.integers(0, 4), st.sampled_from("A/_. "))
def test_p1_object_keys_round_trip_and_a_changed_segment_is_refused(product, environment, day, run, ms, segment, junk):
    """The same ``KEY_PATTERN`` is the bronze notebook's Spark ``regexp_extract`` pattern."""
    key = f"{product}/{environment}/{day.isoformat()}/{run}/{ms}.json"
    assert la.parse_object_key(key) == {"product": product, "environment": environment, "object_date": day, "root_run_id": run}
    parts = key.split("/")
    parts[segment] = junk + parts[segment]
    assert la.parse_object_key("/".join(parts)) is None


@settings(derandomize=True, max_examples=200)
@given(st.sampled_from(["password", "secret", "token", "access_key", "credential"]), st.from_regex(r"[A-Za-z0-9]{6,20}", fullmatch=True))
def test_p7_sql_never_keeps_a_secret_value(key, value):
    for sql in (f"CREATE TABLE t OPTIONS ('{key}' = '{value}')", f"SET {key} = '{value}'", f"CREATE USER u IDENTIFIED BY '{value}'"):
        redacted = la.redact_sql(sql)
        assert redacted is not None and f"'{value}'" not in redacted


def test_sql_is_truncated_and_non_text_gives_none():
    assert la.redact_sql("x" * 30000) == "x" * la.SQL_LIMIT
    assert la.redact_sql(None) is None and la.redact_sql("") is None and la.redact_sql(5) is None


def test_each_silver_table_parses_only_what_it_reads():
    """Column lineage (by far the largest facet) is parsed only for lineage_column (production ran out of memory)."""
    run, dataset, column = (la.SILVER_SCHEMA[t] for t in (la.RUN_TABLE, la.DATASET_TABLE, la.COLUMN_TABLE))
    for schema in (run, dataset, column):
        assert "eventTime:string" in schema and "runId:string" in schema and "spark_applicationDetails:" in schema
        assert "spark_properties" not in schema and "environment-properties" not in schema and "logicalPlan" not in schema
    assert "inputs:" not in run and "outputs:" not in run
    assert "columnLineage" not in dataset and "outputStatistics:" in dataset and "symlinks:" in dataset
    assert column.count("columnLineage") == 1 and "outputStatistics" not in column and "schema:" not in column
    assert "from_json(payload, " in la.events_sql("v", column) and "columnLineage" in la.events_sql("v", column)


def test_column_inputs_are_resolved_by_a_join_not_a_search_per_row():
    sql = la.column_rows_sql("ev")
    assert "LEFT JOIN (" in sql and "ON n.run_id = c.run_id AND n.namespace = c.input_namespace AND n.name = c.input_name" in sql
    assert "filter(concat(" not in sql


def test_events_are_parsed_by_spark_from_bronze_rows_without_a_parse_error():
    sql = la.events_sql("lineage_batch")
    assert "from_json(payload, " in sql and "WHERE parse_error IS NULL" in sql
    assert "try_cast(e.eventTime AS TIMESTAMP) AS event_time" in sql and "e.run.runId IS NOT NULL" in sql


def test_every_silver_query_selects_the_silver_columns_by_name():
    for table, build in la.SILVER_SQL.items():
        sql = build("lineage_events")
        selected = set(re.findall(r"AS (\w+)", sql)) | set(la.SILVER_KEY_COLUMNS[table])
        missing = {name for name, _ in la.SILVER_COLUMNS[table]} - selected - {"loaded_at"}
        assert not missing, (table, missing)


def test_runs_redact_sql_with_the_udf_and_columns_explode_every_level():
    assert f"{la.REDACT_UDF}(e.job.facets.sql.query) AS sql" in la.run_rows_sql("ev")
    sql = la.column_rows_sql("ev")
    for part in ("explode(e.outputs)", "explode(map_entries(o.facets.columnLineage.fields))", "explode(f.value.inputFields)", "LATERAL VIEW OUTER explode(i.transformations)"):
        assert part in sql
    assert "coalesce(t.type, '') AS transformation_type" in sql


def test_datasets_take_the_newest_known_value_per_field():
    sql = la.dataset_rows_sql("ev")
    assert "max_by(row_count, CASE WHEN row_count IS NOT NULL THEN event_time END) AS row_count" in sql
    assert "bool_or(self_reference) AS self_reference" in sql and "exists(e.outputs, o -> o.namespace = d.namespace AND o.name = d.name)" in sql
