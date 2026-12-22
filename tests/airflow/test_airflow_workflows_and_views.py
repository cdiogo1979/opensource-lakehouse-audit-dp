"""The airflow workflows and gold views (C5, C6, AR-19, AR-20): shape, schedule, file rules and each view's intent."""

import json
import re
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY_ROOT / "workflows" / "airflow"
VIEWS = REPOSITORY_ROOT / "materialized_views" / "airflow"
NAMES = ["mv_airflow_failed_run", "mv_airflow_run_day", "mv_airflow_task_failure_day", "mv_airflow_user_action_day"]
SILVER = {"airflow_dag_run", "airflow_task_attempt", "airflow_audit_log"}


def workflow(name):
    return json.loads((WORKFLOWS / f"{name}.json").read_text(encoding="utf-8"))


def text(name):
    return (VIEWS / f"{name}.sql").read_text(encoding="utf-8")


def test_the_hourly_load_runs_at_35_bronze_then_silver():
    spec = workflow("airflow_audit")
    assert spec["apiVersion"] == "lakehouse.local/workflow/v1" and spec["name"] == "airflow_audit"
    assert spec["schedule"] == "35 9,21 * * *"
    bronze_task, silver_task = spec["tasks"]
    assert (bronze_task["name"], bronze_task["entrypoint"]) == ("airflow_audit_brz_load", "bronze/bronze_ingestion.py")
    assert (silver_task["name"], silver_task["entrypoint"], silver_task["runs_after"]) == ("airflow_audit_load", "silver/silver_processing.py", ["airflow_audit_brz_load"])
    for task in spec["tasks"]:
        assert (REPOSITORY_ROOT / "notebooks/workload/airflow" / task["entrypoint"]).is_file()
        assert "args" not in task and task["retries"] == 1


def test_the_deploy_is_manual():
    spec = workflow("airflow_deploy")
    assert spec["schedule"] is None and spec["tasks"] == [{"name": "airflow_audit_brz_create", "entrypoint": "deploy/deploy_bronze_tables.py"}]


def test_the_load_doesnt_share_a_minute_with_the_other_loads():
    minutes = {json.loads(path.read_text())["schedule"].split()[0] for path in (REPOSITORY_ROOT / "workflows").glob("*/*_audit.json")}
    assert len(minutes) == 4 and workflow("airflow_audit")["schedule"].split()[0] == "35"


def test_every_environment_names_the_source():
    for name in ("dev", "uat", "prod"):
        assert 'airflow_audit_source: "airflow_audit.audit_export"' in (REPOSITORY_ROOT / "configs" / f"{name}.yml").read_text()


def test_exactly_the_planned_views_exist():
    assert sorted(path.stem for path in VIEWS.glob("*.sql")) == NAMES


@pytest.mark.parametrize("name", NAMES)
def test_platform_file_rules_and_refresh(name):
    sql = text(name)
    assert re.match(r"CREATE MATERIALIZED VIEW \$\{mv_database\}\." + name + r"\nCOMMENT '[^';]+'\n", sql)
    assert ";" not in sql
    assert set(re.findall(r"\$\{[^}]*\}", sql)) == {"${mv_database}", "${catalog}", "${namespace}"}
    assert "PARTITION BY event_date" in sql and "REFRESH ASYNC START('2026-12-01 09:45:00') EVERY (INTERVAL 12 HOUR)" in sql
    assert set(re.findall(r"\$\{catalog\}\.\$\{namespace\}\.(\w+)", sql)) <= SILVER


@pytest.mark.parametrize("name", NAMES)
def test_no_view_exposes_argument_values_extra_commands_or_hosts(name):
    body = text(name).split("\nAS\n", 1)[1].lower()
    for column in ("conf", "extra", "command", "hostname", "payload"):
        assert not re.search(rf"\b(\w+\.)?{column}\b", body), (name, column)


def test_the_run_view_counts_failures_durations_and_delays():
    sql = text("mv_airflow_run_day")
    for column in ("AS runs", "AS failed_runs", "AS avg_duration_seconds", "AS max_delay_seconds"):
        assert column in sql
    assert "GROUP BY event_date, data_product, environment, workflow, dag_id, run_type, actor_type, state" in sql


def test_the_task_view_counts_only_attempted_tries_and_upstream_failures_separately():
    sql = text("mv_airflow_task_failure_day")
    assert "SUM(CASE WHEN attempted THEN 1 ELSE 0 END) AS attempts" in sql
    assert "SUM(CASE WHEN NOT attempted AND state = 'upstream_failed' THEN 1 ELSE 0 END) AS upstream_failed" in sql


def test_the_user_action_view_leaves_out_task_state_changes():
    assert "WHERE event_category IN ('cli', 'user_action')" in text("mv_airflow_user_action_day")


def test_the_failed_run_view_lists_argument_names_and_failed_tasks_only():
    sql = text("mv_airflow_failed_run")
    assert "array_join(r.conf_argument_names, ', ') AS conf_argument_names" in sql and "WHERE r.failed" in sql
    assert "WHERE attempted AND failed" in sql
