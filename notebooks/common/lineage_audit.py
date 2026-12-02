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

import json
import re
from datetime import date, datetime
from typing import Any, Iterable, Mapping, Optional

from notebooks.common.audit_sql import redact_credentials, to_int, utc_naive

_ISO_TIME = re.compile(r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:?\d{2})?")

# --- Source and contracts (LR-1 to LR-5, LR-17) ------------------------------------------

DEFAULT_SOURCE = "s3a://lakehouse-lineage/"
_SOURCE = re.compile(r"s3a://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/")
GLOB = "*/*/*/*/*.json"
# The object key below the bucket; the same text is the Spark ``regexp_extract`` pattern.
KEY_PATTERN = r"^([a-z0-9][a-z0-9-]*)/([a-z0-9][a-z0-9-]*)/([0-9]{4}-[0-9]{2}-[0-9]{2})/" r"([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/([0-9]+)\.json$"
_KEY = re.compile(KEY_PATTERN)
MAX_FILE_AGE = "31d"
SQL_LIMIT = 20_000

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


# --- Event access (LR-21) ----------------------------------------------------------------


def parse_event(payload: Any) -> Optional[dict]:
    """The event as a dict, or ``None`` for anything that isn't a JSON object."""
    if isinstance(payload, Mapping):
        return dict(payload)
    if not isinstance(payload, (str, bytes)):
        return None
    try:
        value = json.loads(payload)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _get(value: Any, *path: str) -> Any:
    for part in path:
        if not isinstance(value, Mapping):
            return None
        value = value.get(part)
    return value


def _text(value: Any) -> Optional[str]:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return value or None
    return None


def _list(value: Any) -> list:
    return [item for item in value if isinstance(item, Mapping)] if isinstance(value, list) else []


def _bool(value: Any) -> Optional[bool]:
    return value if isinstance(value, bool) else None


def _meta(row: Mapping) -> dict:
    """The bronze fields every silver row carries."""
    return {
        "event_date": row.get("object_date"),
        "product": row.get("product"),
        "environment": row.get("environment"),
        "first_copied_at": row.get("copied_at"),
        "copy_task": row.get("copy_task"),
    }


def event_timestamp(value: Any) -> Optional[datetime]:
    """An OpenLineage ``eventTime`` as a UTC ``datetime`` without time zone (LR-21).

    OpenLineage writes 1 to 9 fraction digits (``11:35:47.12Z``), which Python 3.10's
    ``fromisoformat`` refuses: the fraction is normalized to microseconds first.
    """
    if not isinstance(value, str):
        return None
    match = _ISO_TIME.fullmatch(value.strip())
    if not match:
        return None
    day, clock, fraction, zone = match.groups()
    zone = "+00:00" if zone in (None, "Z") else (zone if ":" in zone else zone[:3] + ":" + zone[3:])
    return utc_naive(f"{day}T{clock}.{(fraction or '0')[:6].ljust(6, '0')}{zone}")


# --- Runs (LR-7 to LR-12) ----------------------------------------------------------------

STATE_RANK = {"START": 1, "RUNNING": 2, "COMPLETE": 3, "FAIL": 3, "ABORT": 3}


def root_task(root_namespace: Optional[str], root_name: Optional[str], job_namespace: Optional[str]) -> tuple:
    """``(dag_id, task_id)`` of an Airflow root job ``<dag_id>.<task_id>`` in the run's own namespace, else ``(None, None)`` (LR-8)."""
    if not root_name or not job_namespace or root_namespace != job_namespace or "." not in root_name:
        return None, None
    dag_id, task_id = root_name.split(".", 1)
    return (dag_id, task_id) if dag_id and task_id else (None, None)


def redact_sql(sql: Any) -> Optional[str]:
    """SQL text with credentials as ``'***'``, at most ``SQL_LIMIT`` characters (LR-12)."""
    text = _text(sql)
    if text is None:
        return None
    try:
        redacted = redact_credentials(text)
    except Exception:  # noqa: BLE001 - unparseable SQL is dropped rather than kept unredacted
        return None
    return redacted[:SQL_LIMIT] if redacted else None


def duration_seconds(started_at: Optional[datetime], ended_at: Optional[datetime]) -> Optional[float]:
    if started_at is None or ended_at is None or ended_at < started_at:
        return None
    return (ended_at - started_at).total_seconds()


def run_row(event: Mapping, row: Mapping) -> Optional[dict]:
    """One ``lineage_run`` row from an event and its bronze row, or ``None`` without a run ID."""
    run_id = _text(_get(event, "run", "runId"))
    if run_id is None:
        return None
    event_type = _text(event.get("eventType"))
    event_time = event_timestamp(event.get("eventTime"))
    rank = STATE_RANK.get(event_type or "", 0)
    if event_time is None:
        rank = 0
    job_namespace = _text(_get(event, "job", "namespace"))
    job_type = _text(_get(event, "job", "facets", "jobType", "jobType"))
    facets = _get(event, "run", "facets")
    parent = _get(facets, "parent")
    root = _get(parent, "root") if isinstance(_get(parent, "root"), Mapping) else parent
    root_namespace, root_name = _text(_get(root, "job", "namespace")), _text(_get(root, "job", "name"))
    dag_id, task_id = root_task(root_namespace, root_name, job_namespace)
    app = _get(facets, "spark_applicationDetails")
    engine = _get(facets, "processing_engine")
    started_at = event_time if event_type == "START" and rank else None
    ended_at = event_time if rank == 3 else None
    return {
        **_meta(row),
        "run_id": run_id,
        "root_run_id": row.get("root_run_id"),
        "job_namespace": job_namespace,
        "job_name": _text(_get(event, "job", "name")),
        "run_level": ("application" if job_type == "APPLICATION" else "action") if job_type else None,
        "job_type": job_type,
        "processing_type": _text(_get(event, "job", "facets", "jobType", "processingType")),
        "parent_run_id": _text(_get(parent, "run", "runId")),
        "parent_job_name": _text(_get(parent, "job", "name")),
        "root_job_name": root_name,
        "root_dag_id": dag_id,
        "root_task_id": task_id,
        "application_id": _text(_get(app, "applicationId")),
        "app_name": _text(_get(app, "appName")),
        "spark_user": _text(_get(app, "userName")),
        "spark_version": _text(_get(engine, "version")),
        "openlineage_version": _text(_get(engine, "openlineageAdapterVersion")),
        "sql": redact_sql(_get(event, "job", "facets", "sql", "query")),
        "state": event_type if rank else None,
        "state_rank": rank,
        "state_time": event_time if rank else None,
        "started_at": started_at,
        "ended_at": ended_at,
        "duration_seconds": duration_seconds(started_at, ended_at),
    }


def _state_key(row: Mapping) -> tuple:
    return (row.get("state_rank") or 0, row.get("state_time") or datetime.min, row.get("state") or "")


def _least(a, b):
    return b if a is None else a if b is None else min(a, b)


def _greatest(a, b):
    return b if a is None else a if b is None else max(a, b)


def combine_runs(stored: Mapping, incoming: Mapping) -> dict:
    """Two rows of one run as one (LR-9 to LR-11, the same rules as the MERGE)."""
    result = {name: (stored.get(name) if stored.get(name) is not None else incoming.get(name)) for name, _ in SILVER_COLUMNS[RUN_TABLE]}
    winner = incoming if _state_key(incoming) > _state_key(stored) else stored
    for name in RUN_STATE_COLUMNS:
        result[name] = winner.get(name)
    result["state_rank"] = result["state_rank"] or 0
    result["started_at"] = _least(stored.get("started_at"), incoming.get("started_at"))
    result["ended_at"] = _greatest(stored.get("ended_at"), incoming.get("ended_at"))
    result["duration_seconds"] = duration_seconds(result["started_at"], result["ended_at"])
    for name in WRITE_ONCE_COLUMNS:
        result[name] = _least(stored.get(name), incoming.get(name))
    return result


# --- Datasets (LR-13 to LR-15) ----------------------------------------------------------


def resolve_storage_name(name: Any) -> tuple:
    """``(catalog, namespace, table)`` from a storage name ``<warehouse>/<namespace>/<table>``, else ``(None, None, None)``."""
    if not isinstance(name, str):
        return None, None, None
    parts = name.split("/")
    if len(parts) != 3 or not all(parts):
        return None, None, None
    return parts[0], parts[1], parts[2]


def resolve_dataset(dataset: Mapping) -> tuple:
    """``(catalog, namespace, table)`` from the ``catalog`` and ``symlinks`` facets, else the storage name (LR-13)."""
    facets = _get(dataset, "facets")
    catalog = _text(_get(facets, "catalog", "name"))
    namespace = table = None
    for identifier in _list(_get(facets, "symlinks", "identifiers")):
        name = _text(identifier.get("name"))
        if identifier.get("type") == "TABLE" and name and "." in name:
            namespace, table = name.rsplit(".", 1)
            if namespace and table:
                break
            namespace = table = None
    if catalog and namespace and table:
        return catalog, namespace, table
    path_catalog, path_namespace, path_table = resolve_storage_name(_text(dataset.get("name")))
    if path_table is None:
        return None, None, None
    return catalog or path_catalog, path_namespace, path_table


def _identity(dataset: Mapping) -> Optional[tuple]:
    namespace, name = _text(dataset.get("namespace")), _text(dataset.get("name"))
    return (namespace, name) if namespace and name else None


def dataset_rows(event: Mapping, row: Mapping) -> list:
    """``lineage_dataset`` rows of an event's inputs and outputs (LR-13 to LR-15)."""
    run_id = _text(_get(event, "run", "runId"))
    if run_id is None:
        return []
    outputs = {_identity(d) for d in _list(event.get("outputs"))} - {None}
    event_time = event_timestamp(event.get("eventTime"))
    rows = []
    for direction, datasets, statistics in (("input", event.get("inputs"), ("inputFacets", "inputStatistics")), ("output", event.get("outputs"), ("outputFacets", "outputStatistics"))):
        for dataset in _list(datasets):
            identity = _identity(dataset)
            if identity is None:
                continue
            catalog, namespace, table = resolve_dataset(dataset)
            stats = _get(dataset, *statistics)
            fields = [_text(f.get("name")) for f in _list(_get(dataset, "facets", "schema", "fields"))]
            rows.append(
                {
                    **_meta(row),
                    "run_id": run_id,
                    "direction": direction,
                    "dataset_namespace": identity[0],
                    "dataset_name": identity[1],
                    "job_name": _text(_get(event, "job", "name")),
                    "catalog": catalog,
                    "namespace": namespace,
                    "table_name": table,
                    "storage_layer": _text(_get(dataset, "facets", "storage", "storageLayer")),
                    "file_format": _text(_get(dataset, "facets", "storage", "fileFormat")),
                    "snapshot_id": _text(_get(dataset, "facets", "version", "datasetVersion")),
                    "row_count": to_int(_get(stats, "rowCount")),
                    "file_count": to_int(_get(stats, "fileCount")),
                    "size_bytes": to_int(_get(stats, "size")),
                    "field_names": ",".join(f for f in fields if f) or None,
                    "self_reference": direction == "input" and identity in outputs,
                    "event_time": event_time,
                }
            )
    return rows


DATASET_VALUE_COLUMNS = tuple(name for name, _ in SILVER_COLUMNS[DATASET_TABLE] if name not in SILVER_KEY_COLUMNS[DATASET_TABLE] + WRITE_ONCE_COLUMNS + DATASET_FLAG_COLUMNS + ("loaded_at",))


def combine_datasets(stored: Mapping, incoming: Mapping) -> dict:
    """Two rows of one dataset key as one (LR-14, LR-15, the same rules as the MERGE)."""
    result = dict(stored)
    newer = stored.get("event_time") is None or (incoming.get("event_time") is not None and incoming["event_time"] > stored["event_time"])
    first, second = (incoming, stored) if newer else (stored, incoming)
    for name in DATASET_VALUE_COLUMNS:
        result[name] = first.get(name) if first.get(name) is not None else second.get(name)
    result["self_reference"] = bool(stored.get("self_reference")) or bool(incoming.get("self_reference"))
    result["event_time"] = _greatest(stored.get("event_time"), incoming.get("event_time"))
    for name in WRITE_ONCE_COLUMNS:
        result[name] = _least(stored.get(name), incoming.get(name))
    return result


# --- Columns (LR-16) ---------------------------------------------------------------------


def column_rows(event: Mapping, row: Mapping) -> list:
    """``lineage_column`` rows: one per output field, input field and transformation (LR-16)."""
    run_id = _text(_get(event, "run", "runId"))
    if run_id is None:
        return []
    resolved = {}
    for dataset in _list(event.get("inputs")) + _list(event.get("outputs")):
        identity = _identity(dataset)
        if identity is not None and identity not in resolved:
            resolved[identity] = resolve_dataset(dataset)
    rows = []
    for output in _list(event.get("outputs")):
        out_identity = _identity(output)
        fields = _get(output, "facets", "columnLineage", "fields")
        if out_identity is None or not isinstance(fields, Mapping):
            continue
        out_catalog, out_namespace, out_table = resolved[out_identity]
        for output_field, spec in fields.items():
            output_field = _text(output_field)
            if output_field is None:
                continue
            for source in _list(_get(spec, "inputFields")):
                in_identity, input_field = _identity(source), _text(source.get("field"))
                if in_identity is None or input_field is None:
                    continue
                in_catalog, in_namespace, in_table = resolved.get(in_identity) or resolve_dataset({"name": in_identity[1]})
                transformations = _list(source.get("transformations")) or [{}]
                for transformation in transformations:
                    rows.append(
                        {
                            **_meta(row),
                            "run_id": run_id,
                            "output_namespace": out_identity[0],
                            "output_name": out_identity[1],
                            "output_field": output_field,
                            "input_namespace": in_identity[0],
                            "input_name": in_identity[1],
                            "input_field": input_field,
                            "transformation_type": _text(transformation.get("type")) or "",
                            "transformation_subtype": _text(transformation.get("subtype")) or "",
                            "job_name": _text(_get(event, "job", "name")),
                            "output_catalog": out_catalog,
                            "output_table_namespace": out_namespace,
                            "output_table": out_table,
                            "input_catalog": in_catalog,
                            "input_table_namespace": in_namespace,
                            "input_table": in_table,
                            "transformation_description": _text(transformation.get("description")),
                            "masking": _bool(transformation.get("masking")),
                            "self_reference": in_identity == out_identity,
                        }
                    )
    return rows


def combine_columns(stored: Mapping, incoming: Mapping) -> dict:
    """Insert-only: the stored row stays, with the earliest copy time."""
    result = dict(stored)
    for name in WRITE_ONCE_COLUMNS:
        result[name] = _least(stored.get(name), incoming.get(name))
    return result


# --- Per table (LR-6, LR-18, LR-20) ------------------------------------------------------

BUILDERS = {
    RUN_TABLE: lambda event, row: [r for r in (run_row(event, row),) if r is not None],
    DATASET_TABLE: dataset_rows,
    COLUMN_TABLE: column_rows,
}
COMBINERS = {RUN_TABLE: combine_runs, DATASET_TABLE: combine_datasets, COLUMN_TABLE: combine_columns}


def complete(row: Mapping, table: str) -> bool:
    """A silver row has its key and ``event_date`` (LR-17, LR-19)."""
    return all(row.get(name) is not None for name in SILVER_KEY_COLUMNS[table]) and row.get("event_date") is not None


def silver_rows(table: str, bronze_rows: Iterable[Mapping]) -> tuple:
    """Parse bronze rows into one table's silver rows, reduced per key; returns (rows, skipped).

    A bronze row with a ``parse_error``, an unreadable payload, or no complete silver row is
    skipped and counted (LR-6).
    """
    build, combine, keys = BUILDERS[table], COMBINERS[table], SILVER_KEY_COLUMNS[table]
    chosen: dict = {}
    skipped = 0
    for bronze in bronze_rows:
        event = parse_event(bronze.get("payload")) if not bronze.get("parse_error") else None
        built = [r for r in build(event, bronze) if complete(r, table)] if event is not None else []
        if event is None or (table == RUN_TABLE and not built):
            skipped += 1
            continue
        for row in built:
            key = tuple(row[name] for name in keys)
            chosen[key] = combine(chosen[key], row) if key in chosen else row
    return list(chosen.values()), skipped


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
