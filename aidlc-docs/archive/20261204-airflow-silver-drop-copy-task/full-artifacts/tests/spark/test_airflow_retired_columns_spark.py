"""An Airflow silver table created with copy_task migrates in place and keeps merging (AR-22)."""

import json
from datetime import datetime

from conftest import load_notebook
from notebooks.common import airflow_audit as aa
from notebooks.common.audit_sql import ddl_columns
from notebooks.common.config_loader import EnvironmentConfig
from notebooks.common.spark_frames import merge

NOW = datetime(2026, 12, 4, 17, 35)


def bronze(spark, source, state, updated_at, copied_at):
    payload = {"id": 274, "dag_id": "audit-main-starrocks_audit", "run_id": "r", "run_after": "2026-11-30 13:20:00", "state": state, "updated_at": updated_at}
    row = {source.id_column: "274", "event_time": datetime(2026, 11, 30, 13, 20), "payload": json.dumps(payload), "copied_at": copied_at, "copy_task": "bronze_ingestion"}
    columns = aa.bronze_columns(source)
    return spark.createDataFrame([tuple(row[name] for name, _ in columns)], ddl_columns(columns))


def test_an_old_silver_table_loses_copy_task_and_still_upserts(spark, tmp_path):
    spark.conf.set("spark.sql.catalog.retire", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.retire.type", "hadoop")
    spark.conf.set("spark.sql.catalog.retire.warehouse", f"file:{tmp_path}")
    silver = load_notebook("airflow", "silver/silver_processing.py")
    config = EnvironmentConfig(environment="uat", settings={"catalog_name": "retire", "database_name": "audit"})
    source, table = aa.SOURCES[0], "retire.audit.airflow_dag_run"

    # The table as the previous code created it: the same columns plus copy_task, with one run in it.
    old_columns = (*aa.RUN_COLUMNS, ("copy_task", "STRING"))
    spark.sql(f"CREATE TABLE {table} ({ddl_columns(old_columns)}) USING iceberg PARTITIONED BY (event_date) TBLPROPERTIES ('format-version'='2')")
    first = silver.silver_frame(bronze(spark, source, "running", "2026-11-30 13:20:01", datetime(2026, 11, 30, 13, 35)), source, NOW)
    first.selectExpr("*", "'bronze_ingestion' AS copy_task").writeTo(table).append()

    assert silver.drop_retired_columns(spark, config, "airflow_dag_run") == ["copy_task"]
    assert spark.table(table).columns == [name for name, _ in aa.RUN_COLUMNS]
    assert silver.drop_retired_columns(spark, config, "airflow_dag_run") == []

    newer = silver.silver_frame(bronze(spark, source, "failed", "2026-11-30 13:20:06", datetime(2026, 11, 30, 14, 35)), source, NOW)
    merge(newer, "dag_run_updates", silver.merge_sql(table, "dag_run_updates", "airflow_dag_run"))
    rows = [r.asDict() for r in spark.table(table).collect()]
    assert [(r["dag_run_id"], r["state"], r["first_copied_at"]) for r in rows] == [(274, "failed", datetime(2026, 11, 30, 13, 35))]
