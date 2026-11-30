"""The shared Polaris audit logic (C1): contracts, bronze mapping, silver rules and filter masking (PR-1 to PR-26)."""

import json
from datetime import datetime

import pytest

from notebooks.common import polaris_audit as pa
from notebooks.common.config_loader import EnvironmentConfig

NOW = datetime(2026, 11, 26, 15, 0)
EVENTS = pa.SOURCES_BY_NAME["catalog_event"]
SCANS = pa.SOURCES_BY_NAME["scan_report"]
COMMITS = pa.SOURCES_BY_NAME["commit_report"]

# Shapes seen live on 2026-11-26 (platform intent 20261126-polaris-audit-capture).
LOAD_EVENT = {
    "event_id": "e1",
    "request_id": "r1",
    "event_type": "AFTER_LOAD_TABLE",
    "timestamp_ms": 1795705200123,
    "principal_name": "srv-audit-writer",
    "catalog_id": "lakehouse_uat",
    "catalog_name": "lakehouse_uat",
    "resource_type": "TABLE",
    "resource_identifier": "audit_lhuat.starrocks_audit_event",
    "additional_properties": json.dumps(
        {
            "namespace": "audit_lhuat",
            "table_name": "starrocks_audit_event",
            "table_uuid": "9f4c2fa6-abd0-493c-8576-910d2adfab09",
            "catalog_name": "lakehouse_uat",
            "table_location": "s3://bucket-audit-uat/lakehouse_uat/audit_lhuat/starrocks_audit_event",
            "table_format_version": "2",
            "table_current_snapshot_id": "5467953019764449208",
        }
    ),
}
SCAN = {
    "report_id": "s1",
    "catalog_id": 8999709874019619808,
    "catalog_name": "lakehouse_uat",
    "table_id": 471582816511959934,
    "namespace_name": "audit_lhuat",
    "table_name": "starrocks_audit_event",
    "timestamp_ms": 1795705200456,
    "principal_name": "service-account-srv-starrocks",
    "request_id": None,
    "snapshot_id": 5467953019764449208,
    "schema_id": 0,
    "filter_expression": '(ref(name="event_type") == "(hash-468331c9)" and ref(name="event_date") >= "(date-today)")',
    "projected_field_ids": "1,2",
    "projected_field_names": "state,event_date,user",
    "result_data_files": 3,
    "total_file_size_bytes": 7070,
    "total_planning_duration_ms": 12,
    "metadata": json.dumps({"iceberg-version": "Apache Iceberg 1.10.0", "read.split.target-size": "536870912"}),
}
COMMIT = {
    "report_id": "c1",
    "catalog_name": "lakehouse",
    "namespace_name": "audit_lh",
    "table_name": "polaris_scan_report",
    "table_id": 5,
    "timestamp_ms": 1795705200789,
    "principal_name": "srv-audit-writer",
    "snapshot_id": 7,
    "sequence_number": 3,
    "operation": "append",
    "added_data_files": 2,
    "added_records": 120,
    "total_records": 900,
    "total_duration_ms": 345,
    "attempts": 1,
    "metadata": json.dumps({"engine-name": "spark", "engine-version": "3.5.9", "iceberg-version": "Apache Iceberg 1.10.2"}),
}


def bronze(source, row):
    identifier, event_time, payload, copied_at, task = pa.source_to_bronze(row, source, NOW, "bronze_ingestion")
    return {source.id_column: identifier, "event_time": event_time, "payload": payload, "copied_at": copied_at, "copy_task": task}


# --- Contracts and names ---------------------------------------------------------------


def test_sources_follow_the_naming_and_the_application_design():
    assert [(s.name, s.view, s.id_column, s.bronze_table, s.silver_table) for s in pa.SOURCES] == [
        ("catalog_event", "polaris_events", "event_id", "polaris_catalog_event_pg_brz", "polaris_catalog_event"),
        ("scan_report", "polaris_scan_reports", "report_id", "polaris_scan_report_pg_brz", "polaris_scan_report"),
        ("commit_report", "polaris_commit_reports", "report_id", "polaris_commit_report_pg_brz", "polaris_commit_report"),
    ]
    for source in pa.SOURCES:
        names = [name for name, _ in pa.SILVER_COLUMNS[source.name]]
        assert len(names) == len(set(names)) and names[0] == source.id_column
        assert {"event_time", "event_date", "principal", "actor_type", "data_product", "environment", "payload", "first_copied_at", "loaded_at"} <= set(names)
        assert pa.SILVER_KEY_COLUMNS[source.name] == (source.id_column, "event_date")


def test_source_view_comes_from_the_config_and_is_checked():
    config = EnvironmentConfig(environment="dev", settings={"polaris_audit_source": "polaris_audit.audit_export"})
    assert pa.source_view(config, SCANS) == "polaris_audit.audit_export.polaris_scan_reports"
    assert pa.source_view(EnvironmentConfig(environment="dev", settings={}), EVENTS) == "polaris_audit.audit_export.polaris_events"
    for bad in ("polaris_audit", "a.b.c", "x; DROP TABLE y", "a.`b`"):
        with pytest.raises(ValueError, match="polaris_audit_source"):
            pa.source_view(EnvironmentConfig(environment="dev", settings={"polaris_audit_source": bad}), EVENTS)


# --- Bronze -------------------------------------------------------------------------------


def test_view_rows_become_bronze_tuples_with_utc_time_and_canonical_json():
    identifier, event_time, payload, copied_at, task = pa.source_to_bronze(LOAD_EVENT, EVENTS, NOW, "bronze_ingestion")
    assert identifier == "e1" and copied_at == NOW and task == "bronze_ingestion"
    assert event_time == datetime(2026, 11, 26, 15, 0, 0, 123000)
    assert json.loads(payload) == LOAD_EVENT and payload == json.dumps(LOAD_EVENT, sort_keys=True, separators=(",", ":"))


@pytest.mark.parametrize("change", [{"event_id": None}, {"event_id": "  "}, {"timestamp_ms": None}, {"timestamp_ms": "soon"}])
def test_rows_without_id_or_time_are_skipped(change):
    assert pa.source_to_bronze({**LOAD_EVENT, **change}, EVENTS, NOW, "x") is None


# --- Catalog events ---------------------------------------------------------------------


def test_a_load_event_in_silver():
    row = pa.enrich(EVENTS, bronze(EVENTS, LOAD_EVENT))
    assert row["phase"] == "after" and row["operation"] == "LOAD_TABLE" and row["operation_category"] == "read"
    assert (row["principal"], row["actor_type"]) == ("srv-audit-writer", "product_writer")
    assert (row["catalog_name"], row["namespace"], row["object_name"]) == ("lakehouse_uat", "audit_lhuat", "starrocks_audit_event")
    assert (row["data_product"], row["environment"]) == ("audit", "uat")
    assert row["table_format_version"] == 2 and row["table_snapshot_id"] == 5467953019764449208
    assert json.loads(row["properties"])["table_uuid"] == "9f4c2fa6-abd0-493c-8576-910d2adfab09"
    assert row["event_date"] == row["event_time"].date() and row["first_copied_at"] == NOW


def test_realm_events_have_no_object_and_take_the_environment_from_nothing():
    event = {
        **LOAD_EVENT,
        "event_type": "BEFORE_GET_CONFIG",
        "resource_type": "REALM",
        "resource_identifier": "BEFORE_GET_CONFIG",
        "catalog_id": "",
        "catalog_name": "",
        "additional_properties": '{"warehouse": "lakehouse"}',
    }
    row = pa.enrich(EVENTS, bronze(EVENTS, event))
    assert row["operation_category"] == "config" and row["phase"] == "before"
    assert row["namespace"] is None and row["object_name"] is None and row["catalog_name"] is None


@pytest.mark.parametrize(
    "operation, category",
    [
        ("GET_CONFIG", "config"),
        ("UPDATE_TABLE", "write"),
        ("COMMIT_TRANSACTION", "write"),
        ("CREATE_TABLE", "ddl"),
        ("DROP_VIEW", "ddl"),
        ("RENAME_TABLE", "ddl"),
        ("REGISTER_TABLE", "ddl"),
        ("CREATE_NAMESPACE", "ddl"),
        ("REPLACE_VIEW", "ddl"),
        ("UPDATE_NAMESPACE_PROPERTIES", "ddl"),
        ("CREATE_CATALOG", "admin"),
        ("CREATE_PRINCIPAL", "admin"),
        ("ADD_GRANT_TO_CATALOG_ROLE", "admin"),
        ("REVOKE_PRINCIPAL_ROLE", "admin"),
        ("ROTATE_CREDENTIALS", "admin"),
        ("LIST_PRINCIPALS", "read"),
        ("GET_PRINCIPAL", "read"),
        ("LIST_ASSIGNED_PRINCIPAL_ROLES", "read"),
        ("LOAD_TABLE", "read"),
        ("CHECK_EXISTS_TABLE", "read"),
        ("LOAD_CREDENTIALS", "read"),
        ("SEND_NOTIFICATION", "read"),
        ("SOMETHING_NEW", "other"),
        (None, "other"),
    ],
)
def test_operation_categories(operation, category):
    assert pa.operation_category(operation) == category


@pytest.mark.parametrize(
    "principal, actor",
    [("service-account-srv-starrocks", "platform_service"), ("root", "platform_service"), ("srv-audit-writer", "product_writer"), ("joe-developer", "person"), ("", "unknown"), (None, "unknown")],
)
def test_actor_types(principal, actor):
    assert pa.polaris_actor_type(principal) == actor


def test_secret_named_properties_are_redacted():
    event = {**LOAD_EVENT, "additional_properties": json.dumps({"namespace": "a_lh", "nested": {"s3.secret-access-key": "x", "list": [{"token": "y"}]}, "Password": "z"})}
    properties = json.loads(pa.enrich(EVENTS, bronze(EVENTS, event))["properties"])
    assert properties == {"namespace": "a_lh", "nested": {"s3.secret-access-key": "***", "list": [{"token": "***"}]}, "Password": "***"}


def test_malformed_payloads_never_fail():
    for payload in ("not json", "[]", "{}", json.dumps({"event_type": 5, "additional_properties": "[1]", "resource_identifier": {"x": 1}})):
        row = pa.enrich_catalog_event("e", NOW, payload, NOW, "t")
        assert row["event_id"] == "e" and row["actor_type"] == "unknown" and row["operation_category"] == "other"


# --- Reports ------------------------------------------------------------------------------


def test_a_starrocks_scan_report_in_silver():
    row = pa.enrich(SCANS, bronze(SCANS, SCAN))
    assert (row["principal"], row["actor_type"], row["engine"]) == ("service-account-srv-starrocks", "platform_service", "starrocks")
    assert row["filter_masked"] == '(ref(name="event_type") == ? and ref(name="event_date") >= ?)'
    assert row["filter_expression"] == SCAN["filter_expression"]
    assert row["projected_fields"] == ["state", "event_date", "user"] and row["projected_field_count"] == 3
    assert (row["result_data_files"], row["total_file_size_bytes"], row["planning_duration_ms"], row["skipped_data_files"]) == (3, 7070, 12, None)
    assert (row["data_product"], row["environment"], row["iceberg_version"]) == ("audit", "uat", "Apache Iceberg 1.10.0")


def test_a_spark_commit_report_in_silver():
    row = pa.enrich(COMMITS, bronze(COMMITS, COMMIT))
    assert (row["engine"], row["engine_version"], row["operation"]) == ("spark", "3.5.9", "append")
    assert (row["added_records"], row["total_records"], row["removed_records"], row["duration_ms"], row["attempts"]) == (120, 900, None, 345, 1)
    assert (row["data_product"], row["environment"], row["sequence_number"]) == ("audit", "prod", 3)


# --- Filter masking -----------------------------------------------------------------------


@pytest.mark.parametrize(
    "expression, masked",
    [
        ('ref(name="event_date") == "(date-today)"', 'ref(name="event_date") == ?'),
        ('ref(name="customer_id") == 42', 'ref(name="customer_id") == ?'),
        ('ref(name="v2") < -1.5e3 and ref(name="a") > .5', 'ref(name="v2") < ? and ref(name="a") > ?'),
        ('ref(name="s") in ("a", "b", 3)', 'ref(name="s") in (?)'),
        ('ref(name="s") not in ("(hash-1)", "(hash-2)")', 'ref(name="s") not in (?)'),
        ('not_null(ref(name="x"))  and   true', 'not_null(ref(name="x")) and true'),
        ("ref(name=\"x\") == 'it''s'", 'ref(name="x") == ??'),
        ('ref(name="x") == "unterminated', 'ref(name="x") == ?'),
        ("true", "true"),
        ("", ""),
        (None, None),
    ],
)
def test_mask_filter(expression, masked):
    assert pa.mask_filter(expression) == masked


def test_times_round_trip():
    assert pa.utc_to_ms(pa.ms_to_utc(1795705200123)) == 1795705200123
    assert pa.ms_to_utc(0) == datetime(1970, 1, 1)
