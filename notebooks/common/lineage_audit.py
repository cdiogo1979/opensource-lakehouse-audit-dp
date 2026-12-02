"""Audit logic of the Spark lineage source: contracts, object keys, event parsing and reduction.

Pure Python (standard library only, Python 3.10), no Spark: the ``lineage`` notebooks call
these functions on the driver, and the tests call them directly. Rules are numbered as in
the functional design of intent ``20261202-spark-lineage-audit`` (``LR-n``).

The platform's Spark sessions write OpenLineage events to the bucket ``lakehouse-lineage``
(contract AD-1, intent ``20261202-spark-openlineage-capture``): one compact JSON event per
object ``<product>/<environment>/<yyyy-mm-dd>/<root-run-id>/<epoch-ms>.json``, kept 30 days,
read through ``platform_sources.spark_lineage``.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any, Optional

from notebooks.common.audit_sql import redact_credentials

# --- Source and contracts (LR-1 to LR-5, LR-17) ------------------------------------------

DEFAULT_SOURCE = "s3a://lakehouse-lineage/"
_SOURCE = re.compile(r"s3a://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/")
GLOB = "*/*/*/*/*.json"
# The object key below the bucket; the same text is the Spark ``regexp_extract`` pattern.
KEY_PATTERN = r"^([a-z0-9][a-z0-9-]*)/([a-z0-9][a-z0-9-]*)/([0-9]{4}-[0-9]{2}-[0-9]{2})/" r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/([0-9]+)\.json$"
_KEY = re.compile(KEY_PATTERN)
MAX_FILE_AGE = "31d"
SQL_LIMIT = 20_000
MIN_TIME_SQL = "TIMESTAMP'0001-01-01 00:00:00'"

BRONZE_TABLE = "lineage_openlineage_event_s3_brz"
BRONZE_COLUMNS = (
    ("object_key", "STRING"),
    ("product", "STRING"),
    ("environment", "STRING"),
    ("object_date", "DATE"),
    ("root_run_id", "STRING"),
    ("event_time", "TIMESTAMP"),
    ("event_type", "STRING"),
    ("run_id", "STRING"),
    ("job_namespace", "STRING"),
    ("job_name", "STRING"),
    ("payload", "STRING"),
    ("parse_error", "STRING"),
    ("file_modified_at", "TIMESTAMP"),
    ("copied_at", "TIMESTAMP"),
    ("copy_task", "STRING"),
)

RUN_TABLE, DATASET_TABLE, COLUMN_TABLE = "lineage_run", "lineage_dataset", "lineage_column"
SILVER_TABLES = (RUN_TABLE, DATASET_TABLE, COLUMN_TABLE)
_COPY = (("first_copied_at", "TIMESTAMP"), ("loaded_at", "TIMESTAMP"), ("copy_task", "STRING"))
SILVER_COLUMNS = {
    RUN_TABLE: (
        ("run_id", "STRING"),
        ("event_date", "DATE"),
        ("product", "STRING"),
        ("environment", "STRING"),
        ("root_run_id", "STRING"),
        ("job_namespace", "STRING"),
        ("job_name", "STRING"),
        ("run_level", "STRING"),
        ("job_type", "STRING"),
        ("processing_type", "STRING"),
        ("parent_run_id", "STRING"),
        ("parent_job_name", "STRING"),
        ("root_job_name", "STRING"),
        ("root_dag_id", "STRING"),
        ("root_task_id", "STRING"),
        ("application_id", "STRING"),
        ("app_name", "STRING"),
        ("spark_user", "STRING"),
        ("spark_version", "STRING"),
        ("openlineage_version", "STRING"),
        ("sql", "STRING"),
        ("state", "STRING"),
        ("state_rank", "INT"),
        ("state_time", "TIMESTAMP"),
        ("started_at", "TIMESTAMP"),
        ("ended_at", "TIMESTAMP"),
        ("duration_seconds", "DOUBLE"),
        *_COPY,
    ),
    DATASET_TABLE: (
        ("run_id", "STRING"),
        ("direction", "STRING"),
        ("dataset_namespace", "STRING"),
        ("dataset_name", "STRING"),
        ("event_date", "DATE"),
        ("product", "STRING"),
        ("environment", "STRING"),
        ("job_name", "STRING"),
        ("catalog", "STRING"),
        ("namespace", "STRING"),
        ("table_name", "STRING"),
        ("storage_layer", "STRING"),
        ("file_format", "STRING"),
        ("snapshot_id", "STRING"),
        ("row_count", "BIGINT"),
        ("file_count", "BIGINT"),
        ("size_bytes", "BIGINT"),
        ("field_names", "STRING"),
        ("self_reference", "BOOLEAN"),
        ("event_time", "TIMESTAMP"),
        *_COPY,
    ),
    COLUMN_TABLE: (
        ("run_id", "STRING"),
        ("output_namespace", "STRING"),
        ("output_name", "STRING"),
        ("output_field", "STRING"),
        ("input_namespace", "STRING"),
        ("input_name", "STRING"),
        ("input_field", "STRING"),
        ("transformation_type", "STRING"),
        ("transformation_subtype", "STRING"),
        ("event_date", "DATE"),
        ("product", "STRING"),
        ("environment", "STRING"),
        ("job_name", "STRING"),
        ("output_catalog", "STRING"),
        ("output_table_namespace", "STRING"),
        ("output_table", "STRING"),
        ("input_catalog", "STRING"),
        ("input_table_namespace", "STRING"),
        ("input_table", "STRING"),
        ("transformation_description", "STRING"),
        ("masking", "BOOLEAN"),
        ("self_reference", "BOOLEAN"),
        *_COPY,
    ),
}
SILVER_KEY_COLUMNS = {
    RUN_TABLE: ("run_id",),
    DATASET_TABLE: ("run_id", "direction", "dataset_namespace", "dataset_name"),
    COLUMN_TABLE: (
        "run_id",
        "output_namespace",
        "output_name",
        "output_field",
        "input_namespace",
        "input_name",
        "input_field",
        "transformation_type",
        "transformation_subtype",
    ),
}
WRITE_ONCE_COLUMNS = ("event_date", "first_copied_at")
# Run columns merged field by field (LR-9 to LR-11); the rest keep the first known value.
RUN_STATE_COLUMNS = ("state", "state_rank", "state_time")
RUN_TIME_COLUMNS = ("started_at", "ended_at", "duration_seconds")
DATASET_FLAG_COLUMNS = ("self_reference", "event_time")
DATASET_VALUE_COLUMNS = tuple(name for name, _ in SILVER_COLUMNS[DATASET_TABLE] if name not in SILVER_KEY_COLUMNS[DATASET_TABLE] + WRITE_ONCE_COLUMNS + DATASET_FLAG_COLUMNS + ("loaded_at",))


def source_path(config) -> str:
    """``<lineage_source>*/*/*/*/*.json`` (config ``lineage_source``, LR-1).

    Raises:
        ValueError: The configured value is not ``s3a://<bucket>/``.
    """
    base = config.get("lineage_source") or DEFAULT_SOURCE
    if not isinstance(base, str) or not _SOURCE.fullmatch(base):
        raise ValueError(f"lineage_source must be s3a://<bucket>/ (lowercase bucket name, ending in /), not {base!r}")
    return base + GLOB


def bucket_prefix(config) -> str:
    """The configured source URI, which an object key follows in a file path."""
    source_path(config)
    return config.get("lineage_source") or DEFAULT_SOURCE


def parse_object_key(key: Any) -> Optional[dict]:
    """Product, environment, day and root run ID of an object key, or ``None`` (LR-4)."""
    if not isinstance(key, str):
        return None
    match = _KEY.fullmatch(key)
    if not match:
        return None
    try:
        day = date.fromisoformat(match.group(3))
    except ValueError:
        return None
    return {"product": match.group(1), "environment": match.group(2), "object_date": day, "root_run_id": match.group(4)}


# --- Silver in Spark SQL (LR-6 to LR-21) ------------------------------------------------
#
# The silver job reads each micro-batch as a DataFrame and builds every silver table with the
# SQL below (no rows on the driver). Only credential redaction of SQL text is Python, as the
# UDF ``lineage_redact_sql`` (``redact_sql``).

STATE_RANK = {"START": 1, "RUNNING": 2, "COMPLETE": 3, "FAIL": 3, "ABORT": 3}
REDACT_UDF = "lineage_redact_sql"

_STATS = "struct<rowCount:bigint,size:bigint,fileCount:bigint>"
_TRANSFORMATION = "struct<type:string,subtype:string,description:string,masking:boolean>"
_INPUT_FIELD = f"struct<namespace:string,name:string,field:string,transformations:array<{_TRANSFORMATION}>>"
_NAMES = "catalog:struct<name:string>,symlinks:struct<identifiers:array<struct<namespace:string,name:string,type:string>>>"
_COLUMN_LINEAGE = f"columnLineage:struct<fields:map<string,struct<inputFields:array<{_INPUT_FIELD}>>>>"
# Datasets as each silver table reads them: column lineage (by far the largest facet) only where used.
_DATASET = (
    f"struct<namespace:string,name:string,facets:struct<{_NAMES},"
    "storage:struct<storageLayer:string,fileFormat:string>,"
    "version:struct<datasetVersion:string>,"
    "schema:struct<fields:array<struct<name:string>>>>,"
    f"inputFacets:struct<inputStatistics:{_STATS}>,outputFacets:struct<outputStatistics:{_STATS}>>"
)
_DATASET_NAMES = f"struct<namespace:string,name:string,facets:struct<{_NAMES}>>"
_DATASET_LINEAGE = f"struct<namespace:string,name:string,facets:struct<{_NAMES},{_COLUMN_LINEAGE}>>"
_JOB_REF = "struct<run:struct<runId:string>,job:struct<namespace:string,name:string>>"
_EVENT = (
    "struct<eventTime:string,eventType:string,"
    "run:struct<runId:string,facets:struct<"
    f"parent:struct<run:struct<runId:string>,job:struct<namespace:string,name:string>,root:{_JOB_REF}>,"
    "spark_applicationDetails:struct<applicationId:string,appName:string,userName:string>,"
    "processing_engine:struct<version:string,openlineageAdapterVersion:string>>>,"
    "job:struct<namespace:string,name:string,facets:struct<"
    "jobType:struct<jobType:string,processingType:string>,sql:struct<query:string>>>{datasets}>"
)
EVENT_SCHEMA = _EVENT.format(datasets=f",inputs:array<{_DATASET}>,outputs:array<{_DATASET}>")
SILVER_SCHEMA = {
    RUN_TABLE: _EVENT.format(datasets=""),
    DATASET_TABLE: EVENT_SCHEMA,
    COLUMN_TABLE: _EVENT.format(datasets=f",inputs:array<{_DATASET_NAMES}>,outputs:array<{_DATASET_LINEAGE}>"),
}


def redact_sql(sql: Any) -> Optional[str]:
    """SQL text with credentials as ``'***'``, at most ``SQL_LIMIT`` characters (LR-12; the UDF body)."""
    if not isinstance(sql, str) or not sql:
        return None
    try:
        redacted = redact_credentials(sql)
    except Exception:  # noqa: BLE001 - unparseable SQL is dropped rather than kept unredacted
        return None
    return redacted[:SQL_LIMIT] if redacted else None


def sql_text(value: str) -> str:
    """A Spark SQL string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def events_sql(view: str, schema: str = EVENT_SCHEMA) -> str:
    """The parsed events of a bronze view: bronze fields, the event struct ``e`` and ``event_time`` (LR-6).

    ``schema`` is the silver table's own (``SILVER_SCHEMA``): Spark parses only the fields that
    table reads, so a run or dataset row never holds an event's column lineage.
    """
    return (
        "SELECT object_date, product, environment, root_run_id, copied_at, copy_task, e, "  # nosec B608 - names from module constants and config; no user input
        "try_cast(e.eventTime AS TIMESTAMP) AS event_time "
        f"FROM (SELECT *, from_json(payload, {sql_text(schema)}) AS e FROM {view} WHERE parse_error IS NULL) "
        "WHERE e.run.runId IS NOT NULL AND e.run.runId <> '' AND object_date IS NOT NULL"
    )


def _nonempty(expression: str) -> str:
    return f"nullif({expression}, '')"


def resolved(facets: str, name: str) -> dict:
    """``catalog``, ``namespace``, ``table`` expressions of a dataset (LR-13): facets first, else the storage name."""
    catalog = f"{facets}.catalog.name"
    symlink = f"element_at(filter({facets}.symlinks.identifiers, i -> i.type = 'TABLE' AND i.name RLIKE '^.+[.][^.]+$'), 1).name"
    sym_namespace, sym_table = f"regexp_extract({symlink}, '^(.+)[.]([^.]+)$', 1)", f"regexp_extract({symlink}, '^(.+)[.]([^.]+)$', 2)"
    path_ok = f"(size(split({name}, '/')) = 3 AND NOT exists(split({name}, '/'), p -> p = ''))"
    from_facets = f"({_nonempty(catalog)} IS NOT NULL AND {_nonempty(sym_namespace)} IS NOT NULL AND {_nonempty(sym_table)} IS NOT NULL)"
    return {
        "catalog": f"CASE WHEN {from_facets} THEN {catalog} WHEN {path_ok} THEN coalesce({_nonempty(catalog)}, split({name}, '/')[0]) END",
        "namespace": f"CASE WHEN {from_facets} THEN {sym_namespace} WHEN {path_ok} THEN split({name}, '/')[1] END",
        "table": f"CASE WHEN {from_facets} THEN {sym_table} WHEN {path_ok} THEN split({name}, '/')[2] END",
    }


def _state_rank(event_type: str, time: str) -> str:
    cases = " ".join(f"WHEN {event_type} = '{name}' THEN {rank}" for name, rank in STATE_RANK.items())
    return f"CASE WHEN {time} IS NULL THEN 0 {cases} ELSE 0 END"


def run_rows_sql(events_view: str) -> str:
    """``lineage_run``: one row per run of the batch, reduced with the MERGE's rules (LR-7 to LR-11)."""
    root = "coalesce(e.run.facets.parent.root.job, e.run.facets.parent.job)"
    per_event = f"""
SELECT
    e.run.runId AS run_id, object_date, product, environment, root_run_id, copied_at, copy_task, event_time,
    e.job.namespace AS job_namespace, e.job.name AS job_name,
    CASE WHEN e.job.facets.jobType.jobType IS NULL THEN NULL WHEN e.job.facets.jobType.jobType = 'APPLICATION' THEN 'application' ELSE 'action' END AS run_level,
    e.job.facets.jobType.jobType AS job_type, e.job.facets.jobType.processingType AS processing_type,
    e.run.facets.parent.run.runId AS parent_run_id, e.run.facets.parent.job.name AS parent_job_name,
    {root}.name AS root_job_name,
    CASE WHEN {root}.namespace = e.job.namespace AND {root}.name RLIKE '^[^.]+[.].+$' THEN regexp_extract({root}.name, '^([^.]+)[.](.+)$', 1) END AS root_dag_id,
    CASE WHEN {root}.namespace = e.job.namespace AND {root}.name RLIKE '^[^.]+[.].+$' THEN regexp_extract({root}.name, '^([^.]+)[.](.+)$', 2) END AS root_task_id,
    e.run.facets.spark_applicationDetails.applicationId AS application_id,
    e.run.facets.spark_applicationDetails.appName AS app_name,
    e.run.facets.spark_applicationDetails.userName AS spark_user,
    e.run.facets.processing_engine.version AS spark_version,
    e.run.facets.processing_engine.openlineageAdapterVersion AS openlineage_version,
    {REDACT_UDF}(e.job.facets.sql.query) AS sql,
    e.eventType AS event_type,
    {_state_rank("e.eventType", "event_time")} AS state_rank
FROM {events_view}"""  # nosec B608 - names from module constants and config; no user input
    order = f"struct(state_rank, coalesce(CASE WHEN state_rank > 0 THEN event_time END, {MIN_TIME_SQL}), coalesce(CASE WHEN state_rank > 0 THEN event_type END, ''))"
    attributes = (
        "product",
        "environment",
        "root_run_id",
        "job_namespace",
        "job_name",
        "run_level",
        "job_type",
        "processing_type",
        "parent_run_id",
        "parent_job_name",
        "root_job_name",
        "root_dag_id",
        "root_task_id",
        "application_id",
        "app_name",
        "spark_user",
        "spark_version",
        "openlineage_version",
        "sql",
    )
    kept = ",\n    ".join(f"max({name}) AS {name}" for name in attributes)
    return f"""
SELECT *,
    CASE WHEN ended_at >= started_at THEN CAST((unix_micros(ended_at) - unix_micros(started_at)) / 1000000.0 AS DOUBLE) END AS duration_seconds
FROM (
SELECT
    run_id, min(object_date) AS event_date,
    {kept},
    max_by(CASE WHEN state_rank > 0 THEN event_type END, {order}) AS state,
    CAST(max(state_rank) AS INT) AS state_rank,
    max_by(CASE WHEN state_rank > 0 THEN event_time END, {order}) AS state_time,
    min(CASE WHEN event_type = 'START' AND state_rank > 0 THEN event_time END) AS started_at,
    max(CASE WHEN state_rank = 3 THEN event_time END) AS ended_at,
    min(copied_at) AS first_copied_at, min_by(copy_task, copied_at) AS copy_task
FROM ({per_event})
GROUP BY run_id)"""  # nosec B608 - names from module constants and config; no user input


def _dataset_select(direction: str, array: str, statistics: str) -> str:
    names = resolved("d.facets", "d.name")
    self_reference = "exists(e.outputs, o -> o.namespace = d.namespace AND o.name = d.name)" if direction == "input" else "false"
    return f"""
SELECT
    e.run.runId AS run_id, '{direction}' AS direction, d.namespace AS dataset_namespace, d.name AS dataset_name,
    object_date, product, environment, copied_at, copy_task, event_time, e.job.name AS job_name,
    {names["catalog"]} AS catalog, {names["namespace"]} AS namespace, {names["table"]} AS table_name,
    nullif(d.facets.storage.storageLayer, '') AS storage_layer, nullif(d.facets.storage.fileFormat, '') AS file_format,
    nullif(d.facets.version.datasetVersion, '') AS snapshot_id,
    d.{statistics}.rowCount AS row_count, d.{statistics}.fileCount AS file_count, d.{statistics}.size AS size_bytes,
    nullif(array_join(filter(transform(d.facets.schema.fields, f -> f.name), n -> n IS NOT NULL AND n <> ''), ','), '') AS field_names,
    {self_reference} AS self_reference
FROM {{events}} LATERAL VIEW explode({array}) x AS d
WHERE d.namespace IS NOT NULL AND d.namespace <> '' AND d.name IS NOT NULL AND d.name <> ''"""  # nosec B608 - names from module constants and config; no user input


DATASET_VALUES = ("job_name", "catalog", "namespace", "table_name", "storage_layer", "file_format", "snapshot_id", "row_count", "file_count", "size_bytes", "field_names")


def dataset_rows_sql(events_view: str) -> str:
    """``lineage_dataset``: one row per run, direction and dataset of the batch (LR-13 to LR-15)."""
    rows = " UNION ALL ".join(
        _dataset_select(direction, array, statistics).replace("{events}", events_view)
        for direction, array, statistics in (("input", "e.inputs", "inputFacets.inputStatistics"), ("output", "e.outputs", "outputFacets.outputStatistics"))
    )
    newest = ",\n    ".join(f"max_by({name}, CASE WHEN {name} IS NOT NULL THEN event_time END) AS {name}" for name in DATASET_VALUES)
    return f"""
SELECT
    run_id, direction, dataset_namespace, dataset_name, min(object_date) AS event_date, max(product) AS product, max(environment) AS environment,
    {newest},
    bool_or(self_reference) AS self_reference, max(event_time) AS event_time,
    min(copied_at) AS first_copied_at, min_by(copy_task, copied_at) AS copy_task
FROM ({rows})
GROUP BY run_id, direction, dataset_namespace, dataset_name"""  # nosec B608 - names from module constants and config; no user input


def column_rows_sql(events_view: str) -> str:
    """``lineage_column``: one row per run, output field, input field and transformation of the batch (LR-16)."""
    output = resolved("o.facets", "o.name")
    names = "d -> named_struct('namespace', d.namespace, 'name', d.name, 'facets', named_struct('catalog', d.facets.catalog, 'symlinks', d.facets.symlinks))"
    # Each dataset of a run is resolved once and joined to the column rows: an event can list
    # thousands of datasets and input fields, so a per-row search would grow with their product.
    dataset_names = f"""
SELECT run_id, namespace, name, max(catalog) AS catalog, max(table_namespace) AS table_namespace, max(table_name) AS table_name
FROM (
    SELECT e.run.runId AS run_id, d.namespace AS namespace, d.name AS name,
        {{catalog}} AS catalog, {{namespace}} AS table_namespace, {{table}} AS table_name
    FROM {events_view}
    LATERAL VIEW explode(concat(transform(coalesce(e.inputs, array()), {names}), transform(coalesce(e.outputs, array()), {names}))) xd AS d
)
GROUP BY run_id, namespace, name"""  # nosec B608 - names from module constants and config; no user input
    known = resolved("d.facets", "d.name")
    dataset_names = dataset_names.replace("{catalog}", known["catalog"]).replace("{namespace}", known["namespace"]).replace("{table}", known["table"])
    by_path = resolved("CAST(NULL AS STRUCT<catalog: STRUCT<name: STRING>, symlinks: STRUCT<identifiers: ARRAY<STRUCT<namespace: STRING, name: STRING, type: STRING>>>>)", "c.input_name")
    columns = f"""
SELECT
    e.run.runId AS run_id, o.namespace AS output_namespace, o.name AS output_name, f.key AS output_field,
    i.namespace AS input_namespace, i.name AS input_name, i.field AS input_field,
    coalesce(t.type, '') AS transformation_type, coalesce(t.subtype, '') AS transformation_subtype,
    object_date, product, environment, copied_at, copy_task, e.job.name AS job_name,
    {output["catalog"]} AS output_catalog, {output["namespace"]} AS output_table_namespace, {output["table"]} AS output_table,
    nullif(t.description, '') AS transformation_description, t.masking AS masking,
    (i.namespace = o.namespace AND i.name = o.name) AS self_reference
FROM {events_view}
LATERAL VIEW explode(e.outputs) xo AS o
LATERAL VIEW explode(map_entries(o.facets.columnLineage.fields)) xf AS f
LATERAL VIEW explode(f.value.inputFields) xi AS i
LATERAL VIEW OUTER explode(i.transformations) xt AS t
WHERE o.namespace <> '' AND o.name <> '' AND f.key IS NOT NULL AND f.key <> ''
    AND i.namespace <> '' AND i.name <> '' AND i.field IS NOT NULL AND i.field <> ''"""  # nosec B608 - names from module constants and config; no user input
    rows = f"""
SELECT c.*,
    CASE WHEN n.name IS NOT NULL THEN n.catalog ELSE {by_path["catalog"]} END AS input_catalog,
    CASE WHEN n.name IS NOT NULL THEN n.table_namespace ELSE {by_path["namespace"]} END AS input_table_namespace,
    CASE WHEN n.name IS NOT NULL THEN n.table_name ELSE {by_path["table"]} END AS input_table
FROM ({columns}) c
LEFT JOIN ({dataset_names}) n ON n.run_id = c.run_id AND n.namespace = c.input_namespace AND n.name = c.input_name"""  # nosec B608 - names from module constants and config; no user input
    keys = ", ".join(SILVER_KEY_COLUMNS[COLUMN_TABLE])
    values = (
        "product",
        "environment",
        "job_name",
        "output_catalog",
        "output_table_namespace",
        "output_table",
        "input_catalog",
        "input_table_namespace",
        "input_table",
        "transformation_description",
        "masking",
        "self_reference",
    )
    kept = ",\n    ".join(f"max({name}) AS {name}" for name in values)
    return f"""
SELECT
    {keys}, min(object_date) AS event_date,
    {kept},
    min(copied_at) AS first_copied_at, min_by(copy_task, copied_at) AS copy_task
FROM ({rows})
GROUP BY {keys}"""  # nosec B608 - names from module constants and config; no user input


SILVER_SQL = {RUN_TABLE: run_rows_sql, DATASET_TABLE: dataset_rows_sql, COLUMN_TABLE: column_rows_sql}


# --- Gold: latest lineage per table and per column (LR-24 to LR-28) ----------------------

TABLE_LATEST, COLUMN_LATEST = "lineage_table_latest", "lineage_column_latest"
GOLD_TABLES = (TABLE_LATEST, COLUMN_LATEST)
_GOLD_COPY = (("source_loaded_at", "TIMESTAMP"), ("loaded_at", "TIMESTAMP"))
GOLD_COLUMNS = {
    TABLE_LATEST: (
        ("catalog", "STRING"),
        ("namespace", "STRING"),
        ("table_name", "STRING"),
        ("product", "STRING"),
        ("environment", "STRING"),
        ("last_written_at", "TIMESTAMP"),
        ("last_run_id", "STRING"),
        ("last_job_name", "STRING"),
        ("last_dag_id", "STRING"),
        ("last_task_id", "STRING"),
        ("last_state", "STRING"),
        ("last_snapshot_id", "STRING"),
        ("last_row_count", "BIGINT"),
        ("last_file_count", "BIGINT"),
        ("last_size_bytes", "BIGINT"),
        ("columns", "STRING"),
        ("writes", "BIGINT"),
        ("first_written_at", "TIMESTAMP"),
        ("input_table_count", "BIGINT"),
        ("input_tables", "STRING"),
        *_GOLD_COPY,
    ),
    COLUMN_LATEST: (
        ("catalog", "STRING"),
        ("namespace", "STRING"),
        ("table_name", "STRING"),
        ("column_name", "STRING"),
        ("product", "STRING"),
        ("environment", "STRING"),
        ("table_last_written_at", "TIMESTAMP"),
        ("input_column_count", "BIGINT"),
        ("input_columns", "STRING"),
        ("transformations", "STRING"),
        ("lineage_run_id", "STRING"),
        ("lineage_job_name", "STRING"),
        ("lineage_seen_at", "TIMESTAMP"),
        *_GOLD_COPY,
    ),
}
GOLD_KEY_COLUMNS = {TABLE_LATEST: ("catalog", "namespace", "table_name"), COLUMN_LATEST: ("catalog", "namespace", "table_name", "column_name")}
