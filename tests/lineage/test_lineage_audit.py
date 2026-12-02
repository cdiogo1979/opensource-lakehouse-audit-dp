"""The lineage audit module (L1): object keys, events, runs, datasets, columns (LR-1 to LR-21, P-1 to P-7)."""

import json
from datetime import date, datetime, timedelta

import pytest
from hypothesis import given, settings, strategies as st

from lineage_events import APP_RUN, BRONZE, KEY, ROOT_RUN, action_event, app_event, lineage, table
from notebooks.common import lineage_audit as la

uuids = st.uuids().map(str)
names = st.from_regex(r"[a-z0-9][a-z0-9-]{0,12}", fullmatch=True)


def bronze(event, **extra):
    return {**BRONZE, "payload": json.dumps(event), **extra}


# --- Source and object keys -------------------------------------------------------------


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
    key = f"{product}/{environment}/{day.isoformat()}/{run}/{ms}.json"
    assert la.parse_object_key(key) == {"product": product, "environment": environment, "object_date": day, "root_run_id": run}
    parts = key.split("/")
    parts[segment] = junk + parts[segment]
    assert la.parse_object_key("/".join(parts)) is None


# --- Runs ---------------------------------------------------------------------------------


def test_an_application_start_gives_the_airflow_root_and_the_spark_application():
    row = la.run_row(app_event(), BRONZE)
    assert row["run_id"] == APP_RUN and row["run_level"] == "application" and row["job_name"] == "uat_silver_processing"
    assert (row["root_dag_id"], row["root_task_id"]) == ("default-uat-tpch_medallion", "submit_tpch_region_load")
    assert (row["application_id"], row["app_name"], row["spark_user"]) == ("local-1796210597000", "uat_silver_processing", "spark")
    assert (row["state"], row["state_rank"], row["started_at"], row["ended_at"]) == ("START", 1, datetime(2026, 12, 2, 11, 23, 18, 44000), None)
    assert (row["event_date"], row["product"], row["environment"], row["root_run_id"]) == (date(2026, 12, 2), "default", "uat", ROOT_RUN)


def test_an_action_has_its_application_as_parent_and_its_sql_redacted():
    sql = "MERGE INTO t USING s ON t.k = s.k -- x\n; CREATE TABLE c OPTIONS (password = 'hunter2')"
    row = la.run_row(action_event(sql=sql), BRONZE)
    assert row["run_level"] == "action" and row["parent_run_id"] == APP_RUN and row["root_task_id"] == "submit_tpch_region_load"
    assert "hunter2" not in row["sql"] and "'***'" in row["sql"]
    assert la.run_row(action_event(sql="x" * 30000), BRONZE)["sql"] == "x" * la.SQL_LIMIT


def test_jupyter_runs_have_no_airflow_root():
    event = app_event()
    del event["run"]["facets"]["parent"]
    row = la.run_row(event, {**BRONZE, "environment": "dev"})
    assert row["root_dag_id"] is None and row["root_task_id"] is None and row["parent_run_id"] is None
    assert la.root_task("lakehouse.other.uat", "dag.task", "lakehouse.default.uat") == (None, None)
    assert la.root_task("lakehouse.default.uat", "nodot", "lakehouse.default.uat") == (None, None)


def test_a_run_keeps_the_earliest_start_the_latest_end_and_the_final_state():
    start = la.run_row(action_event("START", "2026-12-02T11:23:22.636Z"), BRONZE)
    running = la.run_row(action_event("RUNNING", "2026-12-02T11:23:26.550Z"), BRONZE)
    done = la.run_row(action_event("COMPLETE", "2026-12-02T11:23:27.132Z"), BRONZE)
    row = la.combine_runs(la.combine_runs(done, running), start)
    assert (row["state"], row["started_at"], row["ended_at"]) == ("COMPLETE", start["started_at"], done["ended_at"])
    assert row["duration_seconds"] == pytest.approx(4.496)


def test_a_run_never_loses_a_known_value_to_a_later_event():
    first = la.run_row(app_event("START"), BRONZE)
    later = la.run_row(app_event("COMPLETE", "2026-12-02T11:30:00Z"), BRONZE)
    later["application_id"] = None
    assert la.combine_runs(first, later)["application_id"] == "local-1796210597000"


@settings(derandomize=True, max_examples=100)
@given(st.lists(st.tuples(st.sampled_from(["START", "RUNNING", "COMPLETE", "FAIL", "OTHER"]), st.integers(0, 3600)), min_size=1, max_size=8), st.randoms())
def test_p2_run_reduction_is_order_and_repeat_independent(events, rng):
    base = datetime(2026, 12, 2, 11)
    rows = [la.run_row(app_event(kind, (base + timedelta(seconds=s)).isoformat() + "Z"), BRONZE) for kind, s in events]
    expected = list(la.silver_rows(la.RUN_TABLE, [bronze(app_event(k, (base + timedelta(seconds=s)).isoformat() + "Z")) for k, s in events])[0])
    shuffled = rows + rng.sample(rows, k=min(len(rows), 3))
    rng.shuffle(shuffled)
    combined = shuffled[0]
    for row in shuffled[1:]:
        combined = la.combine_runs(combined, row)
    assert {k: v for k, v in combined.items() if k != "loaded_at"} == {k: v for k, v in expected[0].items() if k != "loaded_at"}


# --- Datasets -----------------------------------------------------------------------------


def test_datasets_resolve_to_catalog_namespace_and_table_with_statistics():
    source, target = table("tpch_region_db_brz"), table("tpch_region", outputFacets={"outputStatistics": {"rowCount": 5, "size": 1907, "fileCount": 1}})
    rows = la.dataset_rows(action_event(inputs=[source], outputs=[target]), BRONZE)
    by_direction = {r["direction"]: r for r in rows}
    out = by_direction["output"]
    assert (out["catalog"], out["namespace"], out["table_name"]) == ("lakehouse_uat", "default_lhuat", "tpch_region")
    assert (out["row_count"], out["size_bytes"], out["file_count"], out["snapshot_id"]) == (5, 1907, 1, "1225842238618567661")
    assert out["field_names"] == "r_regionkey,r_name" and not by_direction["input"]["self_reference"]


def test_a_merge_target_read_as_input_is_a_self_reference():
    target = table("tpch_region")
    rows = la.dataset_rows(action_event(inputs=[target], outputs=[target]), BRONZE)
    assert [(r["direction"], r["self_reference"]) for r in rows] == [("input", True), ("output", False)]


def test_resolution_falls_back_to_the_storage_name():
    dataset = table("orders")
    del dataset["facets"]["symlinks"]
    assert la.resolve_dataset(dataset) == ("lakehouse_uat", "default_lhuat", "orders")
    assert la.resolve_dataset({"namespace": "file", "name": "/tmp/x"}) == (None, None, None)
    assert la.resolve_dataset({"name": "w/ns/t", "facets": {"symlinks": {"identifiers": [{"name": "nodot", "type": "TABLE"}]}}}) == ("w", "ns", "t")


@settings(derandomize=True, max_examples=200)
@given(st.lists(st.from_regex(r"[a-z_][a-z0-9_]{0,8}", fullmatch=True), min_size=1, max_size=5))
def test_p5_storage_names_resolve_only_with_three_segments(parts):
    resolved = la.resolve_storage_name("/".join(parts))
    assert resolved == (tuple(parts) if len(parts) == 3 else (None, None, None))


@settings(derandomize=True, max_examples=100)
@given(
    st.lists(
        st.tuples(st.integers(0, 10**6), st.one_of(st.none(), st.integers(0, 100)), st.one_of(st.none(), st.text(min_size=1, max_size=5)), st.booleans()),
        min_size=1,
        max_size=6,
        unique_by=lambda e: e[0],
    ),
    st.randoms(),
)
def test_p3_dataset_reduction_is_order_independent_and_keeps_known_values(events, rng):
    base = datetime(2026, 12, 2, 11)
    # The newest event carries every value, as the final (COMPLETE) event does (LR-15).
    newest = max(range(len(events)), key=lambda i: events[i][0])
    events[newest] = (events[newest][0], events[newest][1] or 0, events[newest][2] or "s", events[newest][3])
    rows = []
    for seconds, count, snapshot, merge in events:
        target = table("tpch_region")
        target["facets"]["version"] = {"datasetVersion": snapshot}
        target["outputFacets"] = {"outputStatistics": {"rowCount": count}}
        inputs = [target] if merge else []
        rows += [r for r in la.dataset_rows(action_event(time=(base + timedelta(seconds=seconds)).isoformat() + "Z", inputs=inputs, outputs=[target]), BRONZE)]
    results = []
    for _ in range(3):
        rng.shuffle(rows)
        results.append(_reduce(rows))
    outputs = [[r for r in result if r["direction"] == "output"] for result in results]
    assert outputs[0] == outputs[1] == outputs[2]
    output = next(r for r in results[0] if r["direction"] == "output")
    assert (output["row_count"], output["snapshot_id"]) == (events[newest][1], events[newest][2])
    inputs = [r for r in results[0] if r["direction"] == "input"]
    assert all(r["self_reference"] for r in inputs)


def test_a_newer_event_without_values_never_blanks_known_ones():
    target = table("t", outputFacets={"outputStatistics": {"rowCount": 7}})
    done = la.dataset_rows(action_event("COMPLETE", "2026-12-02T11:00:01Z", outputs=[target]), BRONZE)[0]
    late = la.dataset_rows(action_event("RUNNING", "2026-12-02T11:00:02Z", outputs=[table("t")]), BRONZE)[0]
    late["snapshot_id"] = None
    assert la.combine_datasets(done, late)["row_count"] == 7 and la.combine_datasets(late, done)["snapshot_id"] == done["snapshot_id"]


def _reduce(rows):
    chosen = {}
    for row in rows:
        key = tuple(row[k] for k in la.SILVER_KEY_COLUMNS[la.DATASET_TABLE])
        chosen[key] = la.combine_datasets(chosen[key], row) if key in chosen else row
    return sorted(chosen.values(), key=lambda r: r["direction"])


# --- Columns ------------------------------------------------------------------------------


def test_column_lineage_gives_one_row_per_output_input_field_and_transformation():
    source = table("tpch_region_db_brz")
    target = table("tpch_region")
    target["facets"]["columnLineage"] = lineage(("r_name", source, "r_name"), ("r_regionkey", source, "r_regionkey"), ("r_regionkey", source, "r_name"))
    rows = la.column_rows(action_event(inputs=[source], outputs=[target]), BRONZE)
    assert sorted((r["output_field"], r["input_field"]) for r in rows) == [("r_name", "r_name"), ("r_regionkey", "r_name"), ("r_regionkey", "r_regionkey")]
    row = rows[0]
    assert (row["input_table"], row["output_table"], row["transformation_type"], row["transformation_subtype"], row["masking"], row["self_reference"]) == (
        "tpch_region_db_brz",
        "tpch_region",
        "DIRECT",
        "IDENTITY",
        False,
        False,
    )


def test_a_column_without_transformation_is_kept_with_an_empty_type():
    source, target = table("a"), table("b")
    target["facets"]["columnLineage"] = lineage(("x", source, "y"), transformations=[])
    (row,) = la.column_rows(action_event(inputs=[source], outputs=[target]), BRONZE)
    assert (row["transformation_type"], row["transformation_subtype"]) == ("", "")


def test_an_unlisted_input_dataset_is_resolved_from_its_storage_name():
    target = table("b")
    target["facets"]["columnLineage"] = lineage(("x", table("a", warehouse="lakehouse"), "y"))
    (row,) = la.column_rows(action_event(inputs=[], outputs=[target]), BRONZE)
    assert (row["input_catalog"], row["input_table_namespace"], row["input_table"]) == ("lakehouse", "default_lhuat", "a")


@settings(derandomize=True, max_examples=100)
@given(st.lists(st.tuples(st.sampled_from("abc"), st.sampled_from("xyz"), st.sampled_from([0, 1, 2])), min_size=1, max_size=10))
def test_p6_column_rows_cover_every_input_field_and_never_have_null_keys(pairs):
    source, target = table("a"), table("b")
    target["facets"]["columnLineage"] = lineage(*[(out, source, inp) for out, inp, _ in pairs])
    rows = la.column_rows(action_event(inputs=[source], outputs=[target]), BRONZE)
    assert len(rows) == len(pairs)
    assert all(r[k] is not None for r in rows for k in la.SILVER_KEY_COLUMNS[la.COLUMN_TABLE])


# --- Robustness and security (LR-6, LR-21, P-4, P-7) -----------------------------------------


EVENT_KEYS = ["run", "runId", "job", "facets", "inputs", "outputs", "name", "namespace", "eventType", "eventTime", "parent", "root", "columnLineage", "fields", "inputFields"]
json_scalars = st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(max_size=8)


def json_containers(children):
    return st.lists(children, max_size=3) | st.dictionaries(st.sampled_from(EVENT_KEYS), children, max_size=4)


json_values = st.recursive(json_scalars, json_containers, max_leaves=20)


@settings(derandomize=True, max_examples=300)
@given(st.one_of(st.text(max_size=50), json_values.map(json.dumps)))
def test_p4_parsing_never_raises(payload):
    for table_name in la.SILVER_TABLES:
        rows, skipped = la.silver_rows(table_name, [{**BRONZE, "payload": payload}])
        assert skipped in (0, 1)


def test_rows_with_a_parse_error_or_without_a_run_are_skipped():
    rows, skipped = la.silver_rows(la.RUN_TABLE, [bronze(app_event(), parse_error="invalid_event"), {**BRONZE, "payload": "{"}, bronze({"eventType": "START"}), bronze(app_event())])
    assert len(rows) == 1 and skipped == 3


@settings(derandomize=True, max_examples=200)
@given(st.sampled_from(["password", "secret", "token", "access_key", "credential"]), st.from_regex(r"[A-Za-z0-9]{6,20}", fullmatch=True))
def test_p7_sql_never_keeps_a_secret_value(key, value):
    for sql in (f"CREATE TABLE t OPTIONS ('{key}' = '{value}')", f"SET {key} = '{value}'", f"CREATE USER u IDENTIFIED BY '{value}'"):
        redacted = la.redact_sql(sql)
        assert redacted is not None and f"'{value}'" not in redacted


def test_spark_properties_and_environment_never_reach_silver():
    row = la.run_row(app_event(), BRONZE)
    assert "local[2]" not in json.dumps(row, default=str) and not any("propert" in name for name in row)


@pytest.mark.parametrize(
    "text, expected",
    [
        ("2026-12-02T11:35:47.12Z", datetime(2026, 12, 2, 11, 35, 47, 120000)),
        ("2026-12-02T11:35:47Z", datetime(2026, 12, 2, 11, 35, 47)),
        ("2026-12-02T11:35:47.123456789Z", datetime(2026, 12, 2, 11, 35, 47, 123456)),
        ("2026-12-02T12:35:47.1+01:00", datetime(2026, 12, 2, 11, 35, 47, 100000)),
        ("2026-12-02T11:35:47.1", datetime(2026, 12, 2, 11, 35, 47, 100000)),
        ("2026-13-02T11:35:47Z", None),
        ("yesterday", None),
        (5, None),
    ],
)
def test_event_times_accept_any_fraction_length(text, expected):
    """Live events carry 1 to 3 fraction digits; Python 3.10 parses only 3 or 6 (found in the Spark smoke run)."""
    assert la.event_timestamp(text) == expected


def test_a_two_digit_fraction_still_gives_a_state():
    row = la.run_row(action_event("COMPLETE", "2026-12-02T11:35:47.12Z"), BRONZE)
    assert (row["state"], row["state_rank"], row["ended_at"]) == ("COMPLETE", 3, datetime(2026, 12, 2, 11, 35, 47, 120000))
