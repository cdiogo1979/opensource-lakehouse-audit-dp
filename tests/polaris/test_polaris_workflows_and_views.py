"""The polaris workflows and gold views (C5, AD-4, PR-30): shape, schedule, file rules and each view's intent."""

import json
import re
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY_ROOT / "workflows" / "polaris"
VIEWS = REPOSITORY_ROOT / "materialized_views" / "polaris"
NAMES = ["mv_polaris_catalog_change", "mv_polaris_principal_day", "mv_polaris_table_read_day", "mv_polaris_table_write_day"]
SILVER = {"polaris_catalog_event", "polaris_scan_report", "polaris_commit_report"}


def workflow(name):
    return json.loads((WORKFLOWS / f"{name}.json").read_text(encoding="utf-8"))


def text(name):
    return (VIEWS / f"{name}.sql").read_text(encoding="utf-8")


def test_the_hourly_load_runs_at_50_bronze_then_silver():
    spec = workflow("polaris_audit")
    assert spec["apiVersion"] == "lakehouse.local/workflow/v1" and spec["name"] == "polaris_audit"
    assert spec["schedule"] == "50 10,22 * * *"
    bronze_task, silver_task = spec["tasks"]
    assert (bronze_task["name"], bronze_task["entrypoint"]) == ("polaris_audit_brz_load", "bronze/bronze_ingestion.py")
    assert (silver_task["name"], silver_task["entrypoint"], silver_task["runs_after"]) == ("polaris_audit_load", "silver/silver_processing.py", ["polaris_audit_brz_load"])
    for task in spec["tasks"]:
        assert (REPOSITORY_ROOT / "notebooks/workload/polaris" / task["entrypoint"]).is_file()
        assert "args" not in task and task["retries"] == 1


def test_the_deploy_is_manual():
    spec = workflow("polaris_deploy")
    assert spec["schedule"] is None and spec["tasks"] == [{"name": "polaris_audit_brz_create", "entrypoint": "deploy/deploy_bronze_tables.py"}]


def test_the_load_doesnt_overlap_the_starrocks_load():
    starrocks = json.loads((REPOSITORY_ROOT / "workflows/starrocks/starrocks_audit.json").read_text())
    assert starrocks["schedule"].split()[0] != workflow("polaris_audit")["schedule"].split()[0]


def test_exactly_the_planned_views_exist():
    assert sorted(path.stem for path in VIEWS.glob("*.sql")) == NAMES


@pytest.mark.parametrize("name", NAMES)
def test_platform_file_rules_and_refresh(name):
    sql = text(name)
    assert re.match(r"CREATE MATERIALIZED VIEW \$\{mv_database\}\." + name + r"\nCOMMENT '[^';]+'\n", sql)
    assert ";" not in sql
    assert set(re.findall(r"\$\{[^}]*\}", sql)) == {"${mv_database}", "${catalog}", "${namespace}"}
    assert "PARTITION BY event_date" in sql and "REFRESH ASYNC START('2026-11-27 11:05:00') EVERY (INTERVAL 12 HOUR)" in sql
    assert set(re.findall(r"\$\{catalog\}\.\$\{namespace\}\.(\w+)", sql)) <= SILVER


@pytest.mark.parametrize("name", NAMES)
def test_no_view_exposes_raw_payloads_properties_metadata_or_filters(name):
    body = text(name).split("\nAS\n", 1)[1].lower()
    for column in ("payload", "properties", "metadata", "filter_expression", "filter_masked", "table_location"):
        assert not re.search(rf"\b{column}\b", body), (name, column)


def test_the_catalog_change_view_shows_ddl_and_admin_calls_with_completion():
    sql = text("mv_polaris_catalog_change")
    assert "WHERE operation_category IN ('ddl', 'admin')" in sql
    assert "MAX(CASE WHEN phase = 'after' THEN 1 ELSE 0 END) = 1 AS completed" in sql and "MIN(event_time) AS event_time" in sql


def test_the_principal_view_counts_calls_attempts_and_incomplete_calls():
    sql = text("mv_polaris_principal_day")
    for column in ("AS calls", "AS attempts", "AS incomplete"):
        assert column in sql
    assert "GREATEST(" in sql


def test_read_and_write_views_group_by_table_principal_and_actor():
    for name, extra in (("mv_polaris_table_read_day", "engine"), ("mv_polaris_table_write_day", "operation")):
        group = text(name).split("GROUP BY", 1)[1]
        for column in ("event_date", "catalog_name", "namespace", "table_name", "principal", "actor_type", extra):
            assert column in group, (name, column)
