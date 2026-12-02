"""The full task name in copy_task, and the reset of a subproject's tables (ops/ops_reset_tables.py)."""

import importlib.util
import json
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from notebooks.common import reset_tables as rt
from notebooks.common.config_loader import EnvironmentConfig
from notebooks.common.job_runtime import copy_task

ROOT = Path(__file__).resolve().parents[2]
PROJECTS = ("starrocks", "polaris", "airflow", "lineage")
CONFIG = EnvironmentConfig(
    environment="uat",
    settings={"storage_path": "s3a://bucket-audit-uat/", "catalog_name": "lakehouse_uat", "database_name": "audit_lhuat", "checkpoint_path": "s3ckpt://bucket-audit-uat/checkpoints"},
)


# --- copy_task ------------------------------------------------------------------------------


def test_copy_task_is_the_airflow_task_else_the_notebook(monkeypatch):
    assert copy_task("bronze_ingestion", {"LAKEHOUSE_JOB_NAME": "audit-uat-lineage_audit.lineage_audit_brz_load"}) == "audit-uat-lineage_audit.lineage_audit_brz_load"
    monkeypatch.delitem(sys.modules, "ipykernel", raising=False)
    assert copy_task("bronze_ingestion", {}) == "bronze_ingestion"
    assert copy_task("bronze_ingestion", {"LAKEHOUSE_JOB_NAME": "bad name; drop"}) == "bronze_ingestion"
    monkeypatch.setitem(sys.modules, "ipykernel", SimpleNamespace())
    assert copy_task("bronze_ingestion", {}) == "jupyter.bronze_ingestion"


@pytest.mark.parametrize("project", PROJECTS)
def test_every_bronze_notebook_records_the_task_name(project):
    text = (ROOT / f"notebooks/workload/{project}/bronze/bronze_ingestion.py").read_text()
    assert "from notebooks.common.job_runtime import copy_task" in text and "copy_task(LOADER)" in text
    assert "now, LOADER)" not in text and "sql_text(LOADER)" not in text


@pytest.mark.parametrize("project", PROJECTS)
def test_every_silver_stream_skips_the_reset_delete_snapshot(project):
    text = (ROOT / f"notebooks/workload/{project}/silver/silver_processing.py").read_text()
    assert '.option("streaming-skip-delete-snapshots", "true")' in text


# --- Reset ----------------------------------------------------------------------------------


def test_a_reset_needs_the_environment_as_confirmation():
    assert rt.checked_confirmation(CONFIG, "uat") == "uat"
    for wrong in (None, "", "prod", "UAT", " uat", True):
        with pytest.raises(rt.ResetRefused):
            rt.checked_confirmation(CONFIG, wrong)


def test_the_reset_names_are_checked():
    assert rt.checkpoint_folder(CONFIG, "lineage") == "s3ckpt://bucket-audit-uat/checkpoints/lineage"
    with pytest.raises(rt.ResetRefused):
        rt.checkpoint_folder(CONFIG, "../x")
    with pytest.raises(rt.ResetRefused):
        rt.checkpoint_folder(EnvironmentConfig(environment="uat", settings={"checkpoint_path": "s3a://x/"}), "lineage")
    with pytest.raises(rt.ResetRefused):
        rt.statements(CONFIG, "t; DROP", datetime(2026, 12, 2))


def test_a_table_is_emptied_and_its_older_snapshots_expired():
    assert rt.statements(CONFIG, "lineage_run", datetime(2026, 12, 2, 12, 0, 0)) == [
        "DELETE FROM lakehouse_uat.audit_lhuat.lineage_run",
        "CALL lakehouse_uat.system.expire_snapshots(table => 'audit_lhuat.lineage_run', older_than => TIMESTAMP '2026-12-02 12:00:01', retain_last => 1)",
    ]


class ResetSpark:
    def __init__(self, existing):
        self.existing, self.statements = existing, []
        self.conf = SimpleNamespace(set=lambda *a: None)
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.existing)

    def table(self, name):
        return SimpleNamespace(count=lambda: 3)

    def sql(self, statement):
        self.statements.append(statement)


def test_a_confirmed_reset_empties_existing_tables_then_deletes_the_checkpoints():
    spark, deleted = ResetSpark({"lakehouse_uat.audit_lhuat.a"}), []
    result = rt.reset(spark, CONFIG, "lineage", ("a", "b"), "uat", delete=lambda s, uri: deleted.append(uri) or True)
    assert result["tables"] == [{"table": "a", "result": "emptied", "rows_deleted": 3}, {"table": "b", "result": "absent"}]
    assert spark.statements[0] == "DELETE FROM lakehouse_uat.audit_lhuat.a" and spark.statements[1].startswith("CALL lakehouse_uat.system.expire_snapshots")
    assert deleted == ["s3ckpt://bucket-audit-uat/checkpoints/lineage"] and result["checkpoints_deleted"] is True
    untouched = ResetSpark({"lakehouse_uat.audit_lhuat.a"})
    with pytest.raises(rt.ResetRefused):
        rt.reset(untouched, CONFIG, "lineage", ("a",), "prod", delete=lambda s, uri: pytest.fail("deleted"))
    assert untouched.statements == []


def load(project):
    path = ROOT / f"notebooks/workload/{project}/ops/ops_reset_tables.py"
    spec = importlib.util.spec_from_file_location(f"{project}_ops_reset_tables", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "project, tables",
    [
        ("starrocks", ("starrocks_audit_event_fe_brz", "starrocks_audit_event", "starrocks_audit_table_access")),
        ("polaris", ("polaris_catalog_event_pg_brz", "polaris_catalog_event", "polaris_scan_report_pg_brz", "polaris_scan_report", "polaris_commit_report_pg_brz", "polaris_commit_report")),
        ("lineage", ("lineage_openlineage_event_s3_brz", "lineage_run", "lineage_dataset", "lineage_column", "lineage_table_latest", "lineage_column_latest")),
    ],
)
def test_each_subproject_resets_all_its_tables(project, tables):
    module = load(project)
    assert module.PROJECT == project and tuple(module.TABLES) == tables
    assert module.TASK_ARGS_DEFINITION == {"confirm": {"required": True}}


def test_the_airflow_reset_covers_bronze_and_silver():
    tables = load("airflow").TABLES
    assert set(tables) == {
        "airflow_dag_run_db_brz",
        "airflow_dag_run",
        "airflow_task_instance_db_brz",
        "airflow_task_attempt",
        "airflow_task_history_db_brz",
        "airflow_log_db_brz",
        "airflow_audit_log",
    }


@pytest.mark.parametrize("project", PROJECTS)
def test_each_reset_workflow_is_manual_with_one_task(project):
    spec = json.loads((ROOT / f"workflows/{project}/{project}_reset.json").read_text())
    assert spec["name"] == f"{project}_reset" and spec["schedule"] is None
    assert spec["tasks"] == [{"name": f"{project}_reset_tables", "entrypoint": "ops/ops_reset_tables.py"}]
    assert f'"{project}_reset_tables": {{"confirm"' in spec["description"]
