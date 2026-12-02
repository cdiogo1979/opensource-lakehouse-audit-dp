"""Synthetic OpenLineage events shaped like the platform's (verified 2026-12-02), for the lineage tests."""

from datetime import date, datetime

ROOT_RUN = "02409894-22d0-507b-95f0-488df368a33a"
APP_RUN = "01a2367e-a5cd-71b1-9877-9a90746739b4"
ACTION_RUN = "01a2367e-b294-780f-b0b2-b0ab3013ae82"
NAMESPACE = "lakehouse.default.uat"
TASK = "default-uat-tpch_medallion.submit_tpch_region_load"
KEY = f"default/uat/2026-12-02/{ROOT_RUN}/1796210598044.json"
BRONZE = {
    "object_date": date(2026, 12, 2),
    "product": "default",
    "environment": "uat",
    "root_run_id": ROOT_RUN,
    "parse_error": None,
    "copied_at": datetime(2026, 12, 2, 12, 5),
    "copy_task": "bronze_ingestion",
}


def _parent(run_id, name, root=True):
    parent = {"run": {"runId": run_id}, "job": {"namespace": NAMESPACE, "name": name}}
    if root:
        parent["root"] = {"run": {"runId": ROOT_RUN}, "job": {"namespace": NAMESPACE, "name": TASK}}
    return parent


def app_event(event_type="START", time="2026-12-02T11:23:18.044Z"):
    return {
        "eventTime": time,
        "eventType": event_type,
        "run": {
            "runId": APP_RUN,
            "facets": {
                "parent": _parent(ROOT_RUN, TASK),
                "spark_applicationDetails": {"applicationId": "local-1796210597000", "appName": "uat_silver_processing", "userName": "spark"},
                "processing_engine": {"version": "3.5.9", "name": "spark", "openlineageAdapterVersion": "1.55.0"},
                "spark_properties": {"properties": {"spark.app.name": "uat_silver_processing", "spark.master": "local[2]"}},
            },
        },
        "job": {"namespace": NAMESPACE, "name": "uat_silver_processing", "facets": {"jobType": {"processingType": "BATCH", "integration": "SPARK", "jobType": "APPLICATION"}}},
        "inputs": [],
        "outputs": [],
    }


def table(name, warehouse="lakehouse_uat", ns="default_lhuat", bucket="bucket-default-uat", fields=("r_regionkey", "r_name"), **extra):
    dataset = {
        "namespace": f"s3://{bucket}",
        "name": f"{warehouse}/{ns}/{name}",
        "facets": {
            "catalog": {"framework": "iceberg", "type": "rest", "name": warehouse, "metadataUri": "http://polaris:8181/api/catalog"},
            "symlinks": {"identifiers": [{"namespace": "http://polaris:8181/api/catalog", "name": f"{ns}.{name}", "type": "TABLE"}]},
            "storage": {"storageLayer": "iceberg", "fileFormat": "parquet"},
            "schema": {"fields": [{"name": f, "type": "string"} for f in fields]},
            "version": {"datasetVersion": "1225842238618567661"},
        },
    }
    dataset.update(extra)
    return dataset


def action_event(event_type="COMPLETE", time="2026-12-02T11:23:27.132Z", inputs=None, outputs=None, sql=None):
    facets = {"jobType": {"processingType": "BATCH", "integration": "SPARK", "jobType": "SQL_JOB"}}
    if sql:
        facets["sql"] = {"query": sql}
    return {
        "eventTime": time,
        "eventType": event_type,
        "run": {"runId": ACTION_RUN, "facets": {"parent": _parent(APP_RUN, "uat_silver_processing")}},
        "job": {"namespace": NAMESPACE, "name": "uat_silver_processing.merge_into.lakehouse_uat_default_lhuat_tpch_region", "facets": facets},
        "inputs": inputs if inputs is not None else [],
        "outputs": outputs if outputs is not None else [],
    }


def lineage(*pairs, transformations=None):
    """A ``columnLineage`` facet: ``(output_field, dataset, input_field)`` triples."""
    fields = {}
    for output_field, dataset, input_field in pairs:
        source = {"namespace": dataset["namespace"], "name": dataset["name"], "field": input_field}
        source["transformations"] = transformations if transformations is not None else [{"type": "DIRECT", "subtype": "IDENTITY", "description": "", "masking": False}]
        fields.setdefault(output_field, {"inputFields": []})["inputFields"].append(source)
    return {"fields": fields}
