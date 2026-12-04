"""The Airflow audit logic (C1, AR-1 to AR-21): contracts, bronze mapping, scope, actors, redaction, enrichment, latest version."""

import json
from datetime import date, datetime

import pytest

from notebooks.common import airflow_audit as aa

NOW = datetime(2026, 11, 30, 14, 0)


# --- Contracts (AR-1, AR-2) -----------------------------------------------------------------


def test_sources_views_and_tables():
    assert [(s.name, s.view, s.id_column, s.ms_column, s.bronze_table, s.silver_table) for s in aa.SOURCES] == [
        ("dag_run", "airflow_dag_runs", "id", "updated_at_ms", "airflow_dag_run_db_brz", "airflow_dag_run"),
        ("task_instance", "airflow_task_instances", "id", "updated_at_ms", "airflow_task_instance_db_brz", "airflow_task_attempt"),
        ("task_history", "airflow_task_instance_history", "task_instance_id", "updated_at_ms", "airflow_task_history_db_brz", "airflow_task_attempt"),
        ("audit_log", "airflow_log", "id", "dttm_ms", "airflow_log_db_brz", "airflow_audit_log"),
    ]
    assert aa.bronze_columns(aa.SOURCES[2])[0] == ("task_instance_id", "STRING")


def test_source_view_is_validated():
    assert aa.source_view({}, aa.SOURCES[0]) == "airflow_audit.audit_export.airflow_dag_runs"
    assert aa.source_view({"airflow_audit_source": "x_1.y"}, aa.SOURCES[3]) == "x_1.y.airflow_log"
    for bad in ("airflow_audit", "a.b.c", "a.b; DROP", "a .b", 5):
        with pytest.raises(ValueError, match="airflow_audit_source"):
            aa.source_view({"airflow_audit_source": bad}, aa.SOURCES[0])


def test_silver_contracts_keys_and_write_once_columns():
    for table, columns in aa.SILVER_COLUMNS.items():
        names = [name for name, _ in columns]
        assert len(names) == len(set(names)) and "event_date" in names
        assert set(aa.SILVER_KEY_COLUMNS[table]) <= set(names) and "event_date" not in aa.SILVER_KEY_COLUMNS[table]
        assert names[-3:] == ["payload", "first_copied_at", "loaded_at"] and "copy_task" not in names
        assert aa.RETIRED_SILVER_COLUMNS[table] == ("copy_task",)
    assert aa.UPSERT_TABLES == {"airflow_dag_run", "airflow_task_attempt"}
    assert aa.SILVER_KEY_COLUMNS["airflow_task_attempt"] == ("dag_id", "run_id", "task_id", "map_index", "try_number")


# --- Bronze (AR-3, AR-4) --------------------------------------------------------------------


def test_view_rows_become_bronze_rows_keyed_and_timed_by_their_change():
    row = {"id": 274, "dag_id": "audit-main-starrocks_audit", "updated_at": datetime(2026, 11, 30, 13, 20, 6, 522154), "updated_at_ms": 1796044806522}
    identifier, event_time, payload, copied_at, loader = aa.source_to_bronze(row, aa.SOURCES[0], NOW, "bronze_ingestion")
    assert (identifier, event_time, copied_at, loader) == ("274", datetime(2026, 11, 30, 13, 20, 6, 522000), NOW, "bronze_ingestion")
    assert json.loads(payload)["updated_at"] == "2026-11-30 13:20:06.522154"
    log = aa.source_to_bronze({"id": 5, "dttm_ms": "1796044806522"}, aa.SOURCES[3], NOW, "x")
    assert log[0] == "5" and log[1] == datetime(2026, 11, 30, 13, 20, 6, 522000)


@pytest.mark.parametrize("row", [{"id": None, "updated_at_ms": 1}, {"id": " ", "updated_at_ms": 1}, {"id": 1, "updated_at_ms": None}, {"id": 1, "updated_at_ms": 1.5}])
def test_rows_without_id_or_time_are_skipped(row):
    assert aa.source_to_bronze(row, aa.SOURCES[0], NOW, "x") is None


# --- Scope and actors (AR-6 to AR-8) ----------------------------------------------------------


@pytest.mark.parametrize(
    "dag_id, expected",
    [
        ("audit-main-polaris_audit", ("audit", "prod", "polaris_audit")),
        ("default-uat-test_environment", ("default", "uat", "test_environment")),
        ("my-product-main-load-main-x", ("my-product", "prod", "load-main-x")),
        ("audit-uat-deploy_materialized_views", ("audit", "uat", "deploy_materialized_views")),
        ("platform_cleanup", (None, None, "platform_cleanup")),
        ("-main-x", (None, None, "-main-x")),
        ("audit-main-", (None, None, "audit-main-")),
        (None, (None, None, None)),
    ],
)
def test_dag_ids_give_product_environment_and_workflow(dag_id, expected):
    scope = aa.parse_dag_id(dag_id)
    assert (scope.data_product, scope.environment, scope.workflow) == expected


@pytest.mark.parametrize(
    "run_type, triggered_by, user, expected",
    [
        ("scheduled", "TIMETABLE", None, "scheduler"),
        ("asset_triggered", "ASSET", None, "scheduler"),
        ("manual", "CLI", "default", "platform_service"),
        ("manual", "CLI", None, "platform_service"),
        ("manual", "UI", "joe-developer", "person"),
        ("manual", "REST_API", "srv-audit-writer", "product_writer"),
        ("manual", "REST_API", "srv-jenkins", "platform_service"),
        ("backfill", "BACKFILL", "platform-admin", "person"),
    ],
)
def test_run_actors(run_type, triggered_by, user, expected):
    assert aa.run_actor(run_type, triggered_by, user) == expected


def test_log_actors():
    assert [aa.log_actor(u) for u in (None, "", "airflow", "Default", "joe-developer", "srv-audit-writer")] == [
        "platform_service",
        "platform_service",
        "platform_service",
        "platform_service",
        "person",
        "product_writer",
    ]


# --- Redaction and arguments (AR-10, AR-11, AR-13) --------------------------------------------


def test_conf_keeps_values_except_secret_named_ones():
    conf = '{"task_args": {"load": {"db_password": "p", "days": 1, "nested": {"api_token": "t"}}}, "note": "x"}'
    assert json.loads(aa.redact_conf(conf)) == {"task_args": {"load": {"db_password": "***", "days": 1, "nested": {"api_token": "***"}}}, "note": "x"}
    assert aa.redact_conf("not json") == "not json" and aa.redact_conf(None) is None and aa.redact_conf("{}") == "{}"


def test_argument_names_never_values():
    conf = {"task_args": {"nope": {}, "tpch_region_load": {"silver_lookback_days": 1}, "b": {"a": "secret-value"}}, "extra_key": "v"}
    assert aa.conf_argument_names(json.dumps(conf)) == ["b.a", "extra_key", "tpch_region_load.silver_lookback_days"]
    assert aa.conf_argument_names("[1]") == [] and aa.conf_argument_names("bad") == [] and aa.conf_argument_names(None) == []


def test_cli_commands_lose_secret_values():
    extra = {"host_name": "h", "full_command": "['airflow', 'users', 'create', '--username', 'admin', '--password', 'pw it', '--token=abc', 'db_secret=s', '-p', 'x']"}
    assert aa.log_command(json.dumps(extra)) == "airflow users create --username admin --password *** --token=*** db_secret=*** -p x"
    redacted = json.loads(aa.redact_extra(json.dumps(extra)))
    assert redacted["full_command"][5:7] == ["--password", "***"] and "pw it" not in json.dumps(redacted)
    assert aa.log_command('{"host_name": "h"}') is None and aa.log_command("nope") is None
    assert aa.log_command('{"full_command": "airflow dags list"}') == "airflow dags list"
    assert aa.redact_extra("plain") == "plain" and aa.redact_extra(None) is None


def test_a_command_that_is_not_a_literal_list_is_never_evaluated():
    assert aa.log_command("{\"full_command\": \"[__import__('os').system('x')]\"}") == "[__import__('os').system('x')]"


# --- Categories and times (AR-9, AR-12, AR-14) ------------------------------------------------


@pytest.mark.parametrize(
    "event, category",
    [
        ("running", "task_state"),
        ("state mismatch", "task_state"),
        ("heartbeat timeout", "task_state"),
        ("dag_run_timeout", "task_state"),
        ("cli_dag_trigger", "cli"),
        ("trigger_dag_run", "user_action"),
        ("post_clear_task_instances", "user_action"),
        ("", None),
        (None, None),
    ],
)
def test_event_categories(event, category):
    assert aa.event_category(event) == category


def test_seconds_between():
    a, b = datetime(2026, 11, 30, 13, 20), datetime(2026, 11, 30, 13, 20, 6, 500000)
    assert aa.seconds_between(a, b) == 6.5 and aa.seconds_between(b, a) is None and aa.seconds_between(None, b) is None


# --- Enrichment (AR-6 to AR-21) ---------------------------------------------------------------


def run_payload(**changes):
    data = {
        "id": 274,
        "dag_id": "audit-main-starrocks_audit",
        "run_id": "scheduled__2026-11-30T13:20:00+00:00",
        "run_type": "scheduled",
        "triggered_by": "TIMETABLE",
        "triggering_user_name": None,
        "state": "failed",
        "queued_at": "2026-11-30 13:20:00.100000",
        "start_date": "2026-11-30 13:20:00.251887",
        "end_date": "2026-11-30 13:20:06.522154",
        "logical_date": "2026-11-30 13:20:00",
        "run_after": "2026-11-30 13:20:00",
        "conf": '{"task_args": {"load": {"api_token": "t", "days": 1}}}',
        "updated_at": "2026-11-30 13:20:06.522154",
        "updated_at_ms": 1796044806522,
        "clear_number": 0,
    }
    data.update(changes)
    return json.dumps(data)


def test_runs_are_enriched():
    row = aa.enrich_dag_run("274", NOW, run_payload(), NOW, "bronze_ingestion")
    assert (row["dag_run_id"], row["data_product"], row["environment"], row["workflow"]) == (274, "audit", "prod", "starrocks_audit")
    assert (row["actor_type"], row["failed"], row["event_date"]) == ("scheduler", True, date(2026, 11, 30))
    assert row["duration_seconds"] == pytest.approx(6.270267) and row["queue_seconds"] == pytest.approx(0.151887) and row["delay_seconds"] == pytest.approx(0.251887)
    assert json.loads(row["conf"]) == {"task_args": {"load": {"api_token": "***", "days": 1}}} and row["conf_argument_names"] == ["load.api_token", "load.days"]
    assert (row["first_copied_at"], row["loaded_at"]) == (NOW, None) and "copy_task" not in row
    assert set(row) == {name for name, _ in aa.RUN_COLUMNS}


def test_a_run_without_run_after_falls_back_for_its_date():
    row = aa.enrich_dag_run("9", NOW, run_payload(run_after=None, logical_date=None, created_at="2026-11-29 23:59:59"), NOW, "x")
    assert row["event_date"] == date(2026, 11, 29) and row["delay_seconds"] is None


def attempt_payload(**changes):
    data = {
        "id": "0198-uuid",
        "dag_id": "default-uat-tpch_medallion",
        "run_id": "manual__1",
        "task_id": "load",
        "map_index": -1,
        "try_number": 2,
        "max_tries": 1,
        "state": "failed",
        "start_date": "2026-11-30 10:00:00",
        "end_date": "2026-11-30 10:00:30",
        "duration": 30.5,
        "operator": "PythonOperator",
        "pool": "default_pool",
        "queue": "default",
        "priority_weight": 3,
        "hostname": "abc",
        "executor": None,
        "scheduled_dttm": "2026-11-30 09:59:58",
        "queued_dttm": "2026-11-30 09:59:59",
        "updated_at": "2026-11-30 10:00:31",
        "updated_at_ms": 1,
    }
    data.update(changes)
    return json.dumps(data)


def test_current_and_earlier_tries_share_one_shape():
    current = aa.enrich_task_instance("0198-uuid", NOW, attempt_payload(), NOW, "x")
    history = aa.enrich_task_history("old-uuid", NOW, attempt_payload(id=None, task_instance_id="old-uuid", try_number=1), NOW, "x")
    assert set(current) == set(history) == {name for name, _ in aa.ATTEMPT_COLUMNS}
    assert (current["source"], current["task_instance_id"], current["attempted"], current["retried"], current["failed"]) == ("current", "0198-uuid", True, True, True)
    assert (history["source"], history["task_instance_id"], history["retried"]) == ("history", "old-uuid", False)
    assert current["duration_seconds"] == 30.5 and current["event_date"] == date(2026, 11, 30) and current["environment"] == "uat"


def test_a_task_that_never_ran_is_kept_as_not_attempted():
    row = aa.enrich_task_instance("u", NOW, attempt_payload(try_number=0, state="upstream_failed", start_date=None, end_date=None, duration=None, scheduled_dttm=None, queued_dttm=None), NOW, "x")
    assert (row["attempted"], row["retried"], row["state"], row["duration_seconds"], row["event_date"]) == (False, False, "upstream_failed", None, date(2026, 11, 30))


def test_audit_log_rows_are_enriched():
    payload = json.dumps(
        {
            "id": 77,
            "dttm": "2026-11-30 12:00:01",
            "event": "cli_dag_trigger",
            "dag_id": "audit-uat-polaris_audit",
            "owner": "default",
            "extra": json.dumps({"host_name": "h", "full_command": "['airflow', 'dags', 'trigger', '--conf', '{}', 'audit-uat-polaris_audit']"}),
        }
    )
    row = aa.enrich_audit_log("77", NOW, payload, NOW, "x")
    assert (row["log_id"], row["event_category"], row["actor_type"], row["data_product"], row["environment"]) == (77, "cli", "platform_service", "audit", "uat")
    assert row["command"] == "airflow dags trigger --conf {} audit-uat-polaris_audit" and row["event_date"] == date(2026, 11, 30)
    platform = aa.enrich_audit_log("1", NOW, json.dumps({"id": 1, "dttm": "2026-11-30 01:00:00", "event": "cli_check", "owner": "airflow"}), NOW, "x")
    assert (platform["data_product"], platform["workflow"], platform["command"]) == (None, None, None)
    assert set(row) == {name for name, _ in aa.LOG_COLUMNS}


@pytest.mark.parametrize("payload", ["", "null", "[]", "{", '{"dag_id": 5, "state": {}, "try_number": "x", "conf": 7, "duration": "nan"}'])
def test_enrichment_never_raises_on_odd_content(payload):
    for enricher in aa.ENRICHERS.values():
        row = enricher("1", NOW, payload, NOW, "x")
        assert row["event_date"] == NOW.date()


# --- Latest version (AR-15, AR-16) ------------------------------------------------------------


def test_latest_per_key_keeps_the_newest_and_the_later_of_ties():
    t1, t2 = datetime(2026, 11, 30, 10), datetime(2026, 11, 30, 11)
    rows = [
        {"k": 1, "updated_at": t2, "v": "new"},
        {"k": 1, "updated_at": t1, "v": "old"},
        {"k": 2, "updated_at": t1, "v": "a"},
        {"k": 2, "updated_at": t1, "v": "b"},
        {"k": 3, "updated_at": None, "v": "none"},
        {"k": 3, "updated_at": t1, "v": "dated"},
    ]
    assert [row["v"] for row in aa.latest_per_key(rows, ["k"])] == ["new", "b", "dated"]
    assert [row["v"] for row in aa.first_per_key(rows, ["k"])] == ["new", "a", "none"]


def test_newer():
    t1, t2 = datetime(2026, 1, 1), datetime(2026, 1, 2)
    assert aa.newer(t2, t1) and not aa.newer(t1, t2) and not aa.newer(t1, t1) and aa.newer(None, None) and aa.newer(t1, None) and not aa.newer(None, t1)


def test_rows_without_key_or_date_are_incomplete():
    assert aa.complete({"dag_run_id": 1, "event_date": date(2026, 1, 1)}, "airflow_dag_run")
    assert not aa.complete({"dag_run_id": None, "event_date": date(2026, 1, 1)}, "airflow_dag_run")
    assert not aa.complete({"log_id": 1, "event_date": None}, "airflow_audit_log")
