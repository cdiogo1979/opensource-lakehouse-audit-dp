"""The lineage workflows, config and gold views (L5–L7, LR-22, LR-23): shape, schedule, file rules and each view's intent."""

import json
import re
from pathlib import Path

import pytest

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY_ROOT / "workflows" / "lineage"
VIEWS = REPOSITORY_ROOT / "materialized_views" / "lineage"
NAMES = ["mv_lineage_column_edge_day", "mv_lineage_run_day", "mv_lineage_table_edge_day"]
SILVER = {"lineage_run", "lineage_dataset", "lineage_column"}


def workflow(name):
    return json.loads((WORKFLOWS / f"{name}.json").read_text(encoding="utf-8"))


def text(name):
    return (VIEWS / f"{name}.sql").read_text(encoding="utf-8")


def test_the_hourly_load_runs_at_5_bronze_then_silver_then_gold():
    spec = workflow("lineage_audit")
    assert spec["apiVersion"] == "lakehouse.local/workflow/v1" and spec["name"] == "lineage_audit" and spec["schedule"] == "5 7,19 * * *"
    bronze_task, silver_task, gold_task = spec["tasks"]
    assert (bronze_task["name"], bronze_task["entrypoint"]) == ("lineage_audit_brz_load", "bronze/bronze_ingestion.py")
    assert (silver_task["name"], silver_task["entrypoint"], silver_task["runs_after"]) == ("lineage_load", "silver/silver_processing.py", ["lineage_audit_brz_load"])
    assert (gold_task["name"], gold_task["entrypoint"], gold_task["runs_after"]) == ("lineage_latest_load", "gold/gold_processing.py", ["lineage_load"])
    for task in spec["tasks"]:
        assert (REPOSITORY_ROOT / "notebooks/workload/lineage" / task["entrypoint"]).is_file()
        assert "args" not in task and task["retries"] == 1


def test_the_deploy_is_manual():
    spec = workflow("lineage_deploy")
    assert spec["schedule"] is None and spec["tasks"] == [{"name": "lineage_audit_brz_create", "entrypoint": "deploy/deploy_bronze_tables.py"}]


def test_every_load_has_its_own_minute():
    minutes = [json.loads(path.read_text())["schedule"].split()[0] for path in (REPOSITORY_ROOT / "workflows").glob("*/*_audit.json")]
    assert len(minutes) == len(set(minutes)) == 4


def test_every_environment_names_the_source():
    for name in ("dev", "uat", "prod"):
        assert 'lineage_source: "s3a://lakehouse-lineage/"' in (REPOSITORY_ROOT / "configs" / f"{name}.yml").read_text()


def test_exactly_the_planned_views_exist():
    assert sorted(path.stem for path in VIEWS.glob("*.sql")) == NAMES


@pytest.mark.parametrize("name", NAMES)
def test_platform_file_rules_and_refresh(name):
    sql = text(name)
    assert re.match(
        r"CREATE MATERIALIZED VIEW \$\{mv_database\}\." + name + r"\nCOMMENT '[^';]+'\nPARTITION BY event_date\nREFRESH ASYNC START\('2026-12-02 07:15:00'\) EVERY \(INTERVAL 12 HOUR\)\nAS\n", sql
    )
    assert ";" not in sql
    assert set(re.findall(r"\$\{[^}]*\}", sql)) == {"${mv_database}", "${catalog}", "${namespace}"}
    assert set(re.findall(r"\$\{namespace\}\.(\w+)", sql)) <= SILVER


@pytest.mark.parametrize("name", NAMES)
def test_gold_shows_names_and_counts_only(name):
    sql = text(name).split("\nAS\n", 1)[1]
    for forbidden in ("sql", "payload", "spark_user", "application_id", "transformation_description"):
        assert not re.search(rf"\b{forbidden}\b", sql), forbidden


def test_edges_leave_out_self_references_and_unresolved_tables():
    assert "NOT i.self_reference" in text("mv_lineage_table_edge_day") and "i.table_name IS NOT NULL" in text("mv_lineage_table_edge_day")
    assert "WHERE NOT self_reference AND input_table IS NOT NULL" in text("mv_lineage_column_edge_day")
    assert "WHERE run_level = 'application'" in text("mv_lineage_run_day")


def test_every_view_refresh_starts_in_the_past():
    """A START in the future means no scheduled refresh until then: the view keeps its first contents (found in production, 2026-12-02)."""
    from datetime import datetime

    for path in sorted((REPOSITORY_ROOT / "materialized_views").glob("*/*.sql")):
        start = re.search(r"REFRESH ASYNC START\('([0-9-]+ [0-9:]+)'\)", path.read_text())
        assert start and datetime.fromisoformat(start.group(1)) <= datetime.now(), path.name
