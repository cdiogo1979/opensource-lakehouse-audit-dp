"""Audit logic of the Polaris source: contracts, row mapping and Iceberg filter masking.

Pure Python (standard library only, Python 3.10), no Spark: the ``polaris`` notebooks call
these functions on the driver, and the tests call them directly. Rules are numbered as in
the functional design of intent ``20261126-polaris-catalog-audit`` (``PR-n``); the
source-neutral helpers of ``audit_sql`` (actors, scope, JSON, chunks, dedup) are reused
unchanged.

The platform exposes three views through the StarRocks catalog ``polaris_audit``
(contract AD-1): ``polaris_events``, ``polaris_scan_reports`` and ``polaris_commit_reports``.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Iterator, Mapping, Optional

from notebooks.common.audit_sql import SECRET_KEY, Scope, actor_type, canonical_json, infer_scope, to_int

# --- Sources and contracts (PR-1, PR-2) ------------------------------------------------


@dataclass(frozen=True)
class Source:
    name: str
    view: str
    id_column: str
    bronze_table: str
    silver_table: str


SOURCES = (
    Source("catalog_event", "polaris_events", "event_id", "polaris_catalog_event_pg_brz", "polaris_catalog_event"),
    Source("scan_report", "polaris_scan_reports", "report_id", "polaris_scan_report_pg_brz", "polaris_scan_report"),
    Source("commit_report", "polaris_commit_reports", "report_id", "polaris_commit_report_pg_brz", "polaris_commit_report"),
)
SOURCES_BY_NAME = {source.name: source for source in SOURCES}
DEFAULT_SOURCE = "polaris_audit.audit_export"
_SOURCE_NAME = re.compile(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+")


def bronze_columns(source: Source) -> tuple:
    """The bronze contract of a source (PR-2)."""
    return ((source.id_column, "STRING"), ("event_time", "TIMESTAMP"), ("payload", "STRING"), ("copied_at", "TIMESTAMP"), ("copy_task", "STRING"))


_COPY = (("payload", "STRING"), ("first_copied_at", "TIMESTAMP"), ("loaded_at", "TIMESTAMP"), ("copy_task", "STRING"))
_REPORT_COMMON = (
    ("event_time", "TIMESTAMP"),
    ("event_date", "DATE"),
    ("request_id", "STRING"),
    ("principal", "STRING"),
    ("actor_type", "STRING"),
    ("engine", "STRING"),
    ("engine_version", "STRING"),
    ("iceberg_version", "STRING"),
    ("catalog_name", "STRING"),
    ("namespace", "STRING"),
    ("table_name", "STRING"),
    ("table_id", "BIGINT"),
    ("data_product", "STRING"),
    ("environment", "STRING"),
    ("snapshot_id", "BIGINT"),
)
SCAN_COUNTERS = (
    "result_data_files",
    "result_delete_files",
    "total_file_size_bytes",
    "total_data_manifests",
    "scanned_data_manifests",
    "skipped_data_manifests",
    "total_delete_manifests",
    "scanned_delete_manifests",
    "skipped_delete_manifests",
    "skipped_data_files",
    "skipped_delete_files",
)
COMMIT_COUNTERS = (
    "added_data_files",
    "removed_data_files",
    "total_data_files",
    "added_delete_files",
    "removed_delete_files",
    "total_delete_files",
    "added_records",
    "removed_records",
    "total_records",
    "added_file_size_bytes",
    "removed_file_size_bytes",
    "total_file_size_bytes",
)

SILVER_COLUMNS = {
    "catalog_event": (
        ("event_id", "STRING"),
        ("event_time", "TIMESTAMP"),
        ("event_date", "DATE"),
        ("request_id", "STRING"),
        ("event_type", "STRING"),
        ("phase", "STRING"),
        ("operation", "STRING"),
        ("operation_category", "STRING"),
        ("principal", "STRING"),
        ("actor_type", "STRING"),
        ("resource_type", "STRING"),
        ("resource_identifier", "STRING"),
        ("catalog_name", "STRING"),
        ("namespace", "STRING"),
        ("object_name", "STRING"),
        ("data_product", "STRING"),
        ("environment", "STRING"),
        ("table_uuid", "STRING"),
        ("table_location", "STRING"),
        ("table_format_version", "INT"),
        ("table_snapshot_id", "BIGINT"),
        ("properties", "STRING"),
        *_COPY,
    ),
    "scan_report": (
        ("report_id", "STRING"),
        *_REPORT_COMMON,
        ("schema_id", "INT"),
        ("filter_expression", "STRING"),
        ("filter_masked", "STRING"),
        ("projected_fields", "ARRAY<STRING>"),
        ("projected_field_count", "INT"),
        *((name, "BIGINT") for name in SCAN_COUNTERS),
        ("planning_duration_ms", "BIGINT"),
        ("metadata", "STRING"),
        *_COPY,
    ),
    "commit_report": (
        ("report_id", "STRING"),
        *_REPORT_COMMON,
        ("sequence_number", "BIGINT"),
        ("operation", "STRING"),
        *((name, "BIGINT") for name in COMMIT_COUNTERS),
        ("duration_ms", "BIGINT"),
        ("attempts", "INT"),
        ("metadata", "STRING"),
        *_COPY,
    ),
}
SILVER_KEY_COLUMNS = {source.name: (source.id_column, "event_date") for source in SOURCES}


def source_view(config, source: Source) -> str:
    """``<polaris_audit_source>.<view>`` (config ``polaris_audit_source``, PR-1).

    Raises:
        ValueError: The configured name is not two plain identifiers joined by ``.``.
    """
    base = config.get("polaris_audit_source") or DEFAULT_SOURCE
    if not isinstance(base, str) or not _SOURCE_NAME.fullmatch(base):
        raise ValueError(f"polaris_audit_source must be <catalog>.<database> of letters, digits and _, not {base!r}")
    return f"{base}.{source.view}"


# --- Times (PR-2, PR-3) ----------------------------------------------------------------

EPOCH = datetime(1970, 1, 1)


def ms_to_utc(ms: int) -> datetime:
    """Epoch milliseconds as a naive UTC ``datetime`` (millisecond precision)."""
    return EPOCH + timedelta(milliseconds=ms)


def utc_to_ms(value: datetime) -> int:
    """A naive UTC (or aware) ``datetime`` as epoch milliseconds, truncated."""
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    delta = value - EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000


# --- Bronze (PR-2, PR-5) ---------------------------------------------------------------


def _json_value(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def source_to_bronze(row: Mapping, source: Source, copied_at: datetime, loader: str) -> Optional[tuple]:
    """A view row as a bronze tuple, or ``None`` when it has no id or no integer ``timestamp_ms`` (PR-5)."""
    identifier = row.get(source.id_column)
    ms = to_int(row.get("timestamp_ms"))
    if identifier is None or not str(identifier).strip() or ms is None:
        return None
    try:
        event_time = ms_to_utc(ms)
    except OverflowError:
        return None
    payload = canonical_json({str(key): _json_value(value) for key, value in row.items()})
    return (str(identifier).strip(), event_time, payload, copied_at, loader)


# --- Shared silver rules (PR-11 to PR-14) ----------------------------------------------

SERVICE_ACCOUNT = "service-account-"


def polaris_actor_type(principal: Any) -> str:
    """``audit_sql.actor_type`` of the principal without a leading ``service-account-`` (PR-11)."""
    text = "" if principal is None else str(principal).strip()
    if text.lower().startswith(SERVICE_ACCOUNT):
        text = text[len(SERVICE_ACCOUNT) :]
    return actor_type(text or None)


def scope_of(catalog: Any, namespace: Any) -> Scope:
    """Data product and environment from the catalog and the namespace's first level (PR-12)."""
    first = None if namespace is None else str(namespace).split(".", 1)[0]
    return infer_scope(catalog, first)


REDACTED = "***"


def redact_secrets(value: Any) -> Any:
    """The value with every secret-named key's value replaced by ``***``, recursively (PR-14)."""
    if isinstance(value, Mapping):
        return {key: (REDACTED if SECRET_KEY.search(str(key)) else redact_secrets(item)) for key, item in value.items()}
    if isinstance(value, list):
        return [redact_secrets(item) for item in value]
    return value


def _text(value: Any) -> Optional[str]:
    if value is None or isinstance(value, (dict, list)):
        return None
    text = str(value).strip()
    return text or None


def _json_object(text: Any) -> Optional[dict]:
    if isinstance(text, Mapping):
        return dict(text)
    if not isinstance(text, str):
        return None
    try:
        value = json.loads(text)
    except ValueError:
        return None
    return value if isinstance(value, dict) else None


def _json_text(value: Optional[dict]) -> Optional[str]:
    return None if value is None else canonical_json(redact_secrets(value))


def _load_payload(payload: Any) -> dict:
    value = _json_object(payload)
    return value if value is not None else {}


# --- Catalog events (PR-15 to PR-18) ---------------------------------------------------

PHASES = (("BEFORE_", "before"), ("AFTER_", "after"))


def split_event_type(event_type: Any) -> tuple:
    """``(phase, operation)``: ``("after", "LOAD_TABLE")`` for ``AFTER_LOAD_TABLE``; ``(None, type)`` otherwise (PR-15)."""
    text = _text(event_type)
    if text is None:
        return None, None
    for prefix, phase in PHASES:
        if text.startswith(prefix) and len(text) > len(prefix):
            return phase, text[len(prefix) :]
    return None, text


_DDL = re.compile(r"(CREATE|DROP|RENAME|REGISTER)_(TABLE|VIEW|NAMESPACE|GENERIC_TABLE)")
_ADMIN_WORDS = ("CATALOG", "PRINCIPAL", "ROLE", "GRANT", "POLICY")
_READ_PREFIXES = ("LOAD_", "REFRESH_", "CHECK_EXISTS_", "LIST_", "GET_")
_READ_OTHER = ("SEND_NOTIFICATION", "ATTEMPT_TASK", "LIMIT_REQUEST_RATE")
OPERATION_CATEGORIES = ("config", "write", "ddl", "admin", "read", "other")


def operation_category(operation: Any) -> str:
    """``config``, ``write``, ``ddl``, ``admin``, ``read`` or ``other`` (PR-16)."""
    name = _text(operation)
    if name is None:
        return "other"
    name = name.upper()
    if name == "GET_CONFIG":
        return "config"
    if name in ("UPDATE_TABLE", "COMMIT_TRANSACTION"):
        return "write"
    if _DDL.fullmatch(name) or name in ("REPLACE_VIEW", "UPDATE_NAMESPACE_PROPERTIES"):
        return "ddl"
    is_read = name.startswith(_READ_PREFIXES) or name in _READ_OTHER
    if name in ("ROTATE_CREDENTIALS", "RESET_CREDENTIALS") or (not is_read and any(word in name for word in _ADMIN_WORDS)):
        return "admin"
    if is_read:
        return "read"
    return "other"


OBJECT_RESOURCES = ("TABLE", "VIEW", "GENERIC_TABLE")


def event_object(resource_type: Any, resource_identifier: Any, properties: Mapping) -> tuple:
    """``(namespace, object_name)`` of an event (PR-17)."""
    kind = (_text(resource_type) or "").upper()
    identifier = _text(resource_identifier)
    namespace = _text(properties.get("namespace"))
    name = _text(properties.get("table_name")) or _text(properties.get("view_name"))
    if kind in OBJECT_RESOURCES and identifier and "." in identifier:
        head, _, tail = identifier.rpartition(".")
        namespace = namespace or head
        name = name or tail
    elif kind == "NAMESPACE" and identifier:
        namespace = namespace or identifier
    if kind not in OBJECT_RESOURCES:
        name = None
    return namespace, name


def enrich_catalog_event(event_id: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze catalog event as a silver ``polaris_catalog_event`` row (never raises on content)."""
    data = _load_payload(payload)
    properties = _json_object(data.get("additional_properties")) or {}
    phase, operation = split_event_type(data.get("event_type"))
    catalog = _text(data.get("catalog_name")) or _text(data.get("catalog_id"))
    namespace, name = event_object(data.get("resource_type"), data.get("resource_identifier"), properties)
    scope = scope_of(catalog, namespace)
    principal = _text(data.get("principal_name"))
    return {
        "event_id": str(event_id),
        "event_time": event_time,
        "event_date": event_time.date(),
        "request_id": _text(data.get("request_id")),
        "event_type": _text(data.get("event_type")),
        "phase": phase,
        "operation": operation,
        "operation_category": operation_category(operation),
        "principal": principal,
        "actor_type": polaris_actor_type(principal),
        "resource_type": _text(data.get("resource_type")),
        "resource_identifier": _text(data.get("resource_identifier")),
        "catalog_name": catalog,
        "namespace": namespace,
        "object_name": name,
        "data_product": scope.data_product,
        "environment": scope.environment,
        "table_uuid": _text(properties.get("table_uuid")),
        "table_location": _text(properties.get("table_location")),
        "table_format_version": to_int(properties.get("table_format_version")),
        "table_snapshot_id": to_int(properties.get("table_current_snapshot_id")),
        "properties": _json_text(properties) if properties else None,
        "payload": canonical_json(payload) if isinstance(payload, str) else canonical_json(data),
        "first_copied_at": copied_at,
        "loaded_at": None,
        "copy_task": _text(copy_task),
    }


# --- Iceberg filter masking (PR-25, PR-26) ---------------------------------------------

_FILTER_TOKEN = re.compile(
    r"""
    (?P<ref>ref\(name=)                     # a column reference: its quoted argument is kept
  | (?P<string>"(?:[^"\\]|\\.)*(?:"|$)|'(?:[^'\\]|\\.)*(?:'|$))
  | (?P<number>(?<![A-Za-z0-9_.])[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?(?![A-Za-z0-9_]))
  | (?P<space>\s+)
  | (?P<other>.)
    """,
    re.VERBOSE | re.DOTALL,
)
_LIST = re.compile(r"\b(not in|in) \((?:\?|, )+\)")


def mask_filter(expression: Any) -> Optional[str]:
    """The Iceberg filter with every literal as ``?``; column references kept (PR-25)."""
    if expression is None:
        return None
    text = str(expression)
    out = []
    keep_next_string = False
    for match in _FILTER_TOKEN.finditer(text):
        kind, token = match.lastgroup, match.group()
        if kind == "ref":
            out.append(token)
            keep_next_string = True
            continue
        if kind == "string":
            out.append(token if keep_next_string and token.startswith('"') and token.endswith('"') and len(token) > 1 else "?")
        elif kind == "number":
            out.append("?")
        elif kind == "space":
            out.append(" ")
        else:
            out.append(token)
        keep_next_string = False
    masked = "".join(out).strip()
    return _LIST.sub(lambda m: f"{m.group(1)} (?)", masked)


# --- Scan and commit reports (PR-19, PR-21, PR-22) -------------------------------------


def field_list(text: Any) -> list:
    """Projected field names as a list: split on ``,``, trimmed, empty parts dropped."""
    if text is None or isinstance(text, (dict, list)):
        return []
    return [part.strip() for part in str(text).split(",") if part.strip()]


def engine_of(metadata: Mapping, principal: Optional[str]) -> Optional[str]:
    """``metadata.engine-name``, or ``starrocks`` for StarRocks' catalog identity (PR-19)."""
    engine = _text(metadata.get("engine-name"))
    if engine:
        return engine.lower()
    if principal and principal.lower() == f"{SERVICE_ACCOUNT}srv-starrocks":
        return "starrocks"
    return None


def _report_common(data: dict, report_id: Any, event_time: datetime) -> dict:
    metadata = _json_object(data.get("metadata")) or {}
    principal = _text(data.get("principal_name"))
    catalog, namespace = _text(data.get("catalog_name")), _text(data.get("namespace_name"))
    scope = scope_of(catalog, namespace)
    return {
        "report_id": str(report_id),
        "event_time": event_time,
        "event_date": event_time.date(),
        "request_id": _text(data.get("request_id")),
        "principal": principal,
        "actor_type": polaris_actor_type(principal),
        "engine": engine_of(metadata, principal),
        "engine_version": _text(metadata.get("engine-version")),
        "iceberg_version": _text(metadata.get("iceberg-version")),
        "catalog_name": catalog,
        "namespace": namespace,
        "table_name": _text(data.get("table_name")),
        "table_id": to_int(data.get("table_id")),
        "data_product": scope.data_product,
        "environment": scope.environment,
        "snapshot_id": to_int(data.get("snapshot_id")),
        "metadata": _json_text(metadata) if metadata else None,
    }


def _copy_fields(data: dict, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    return {
        "payload": canonical_json(payload) if isinstance(payload, str) else canonical_json(data),
        "first_copied_at": copied_at,
        "loaded_at": None,
        "copy_task": _text(copy_task),
    }


def enrich_scan_report(report_id: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze scan report as a silver ``polaris_scan_report`` row (never raises on content)."""
    data = _load_payload(payload)
    fields = field_list(data.get("projected_field_names"))
    row = _report_common(data, report_id, event_time)
    row.update(
        {
            "schema_id": to_int(data.get("schema_id")),
            "filter_expression": _text(data.get("filter_expression")),
            "filter_masked": mask_filter(_text(data.get("filter_expression"))),
            "projected_fields": fields,
            "projected_field_count": len(fields),
            "planning_duration_ms": to_int(data.get("total_planning_duration_ms")),
        }
    )
    row.update({name: to_int(data.get(name)) for name in SCAN_COUNTERS})
    row.update(_copy_fields(data, payload, copied_at, copy_task))
    return row


def enrich_commit_report(report_id: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze commit report as a silver ``polaris_commit_report`` row (never raises on content)."""
    data = _load_payload(payload)
    row = _report_common(data, report_id, event_time)
    row.update(
        {
            "sequence_number": to_int(data.get("sequence_number")),
            "operation": _text(data.get("operation")),
            "duration_ms": to_int(data.get("total_duration_ms")),
            "attempts": to_int(data.get("attempts")),
        }
    )
    row.update({name: to_int(data.get(name)) for name in COMMIT_COUNTERS})
    row.update(_copy_fields(data, payload, copied_at, copy_task))
    return row


ENRICHERS: dict = {"catalog_event": enrich_catalog_event, "scan_report": enrich_scan_report, "commit_report": enrich_commit_report}


def enrich(source: Source, row: Mapping) -> dict:
    """A bronze row (Spark ``Row`` or dict) enriched with its source's rules."""
    enricher: Callable = ENRICHERS[source.name]
    return enricher(row[source.id_column], row["event_time"], row["payload"], row["copied_at"], row["copy_task"])


def iter_sources(names: Optional[list] = None) -> Iterator[Source]:
    """The sources in their fixed order (PR-4), optionally restricted to ``names``."""
    for source in SOURCES:
        if names is None or source.name in names:
            yield source


def silver_row(source_name: str, row: Any) -> dict:
    """One bronze row (Spark ``Row`` or mapping) of a source as its silver row (the silver UDF body)."""
    return enrich(SOURCES_BY_NAME[source_name], row)
