"""Audit logic of the Airflow source: contracts, row mapping, scope, actors and redaction.

Pure Python (standard library only, Python 3.10), no Spark: the ``airflow`` notebooks call
these functions on the driver, and the tests call them directly. Rules are numbered as in
the functional design of intent ``20261130-airflow-job-audit`` (``AR-n``); the
source-neutral helpers of ``audit_sql`` and ``polaris_audit`` (actors, JSON, times,
redaction of secret-named keys) are reused unchanged.

The platform exposes four views through the StarRocks catalog ``airflow_audit`` (contract
AD-1, intent ``20261130-airflow-audit-exposure``): ``airflow_dag_runs``,
``airflow_task_instances``, ``airflow_task_instance_history`` and ``airflow_log``.
"""

from __future__ import annotations

import ast
import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional

from notebooks.common.audit_sql import SECRET_KEY, actor_type, canonical_json, to_int, utc_naive
from notebooks.common.polaris_audit import REDACTED, ms_to_utc, redact_secrets, utc_to_ms

__all__ = ["ms_to_utc", "utc_to_ms"]

# --- Sources and contracts (AR-1 to AR-5) -------------------------------------------------


@dataclass(frozen=True)
class Source:
    name: str
    view: str
    id_column: str
    ms_column: str
    bronze_table: str
    silver_table: str


SOURCES = (
    Source("dag_run", "airflow_dag_runs", "id", "updated_at_ms", "airflow_dag_run_db_brz", "airflow_dag_run"),
    Source("task_instance", "airflow_task_instances", "id", "updated_at_ms", "airflow_task_instance_db_brz", "airflow_task_attempt"),
    Source("task_history", "airflow_task_instance_history", "task_instance_id", "updated_at_ms", "airflow_task_history_db_brz", "airflow_task_attempt"),
    Source("audit_log", "airflow_log", "id", "dttm_ms", "airflow_log_db_brz", "airflow_audit_log"),
)
SOURCES_BY_NAME = {source.name: source for source in SOURCES}
DEFAULT_SOURCE = "airflow_audit.audit_export"
_SOURCE_NAME = re.compile(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+")


def bronze_columns(source: Source) -> tuple:
    """The bronze contract of a source (AR-2)."""
    return ((source.id_column, "STRING"), ("event_time", "TIMESTAMP"), ("payload", "STRING"), ("copied_at", "TIMESTAMP"), ("copy_task", "STRING"))


def source_view(config, source: Source) -> str:
    """``<airflow_audit_source>.<view>`` (config ``airflow_audit_source``, AR-1).

    Raises:
        ValueError: The configured name is not two plain identifiers joined by ``.``.
    """
    base = config.get("airflow_audit_source") or DEFAULT_SOURCE
    if not isinstance(base, str) or not _SOURCE_NAME.fullmatch(base):
        raise ValueError(f"airflow_audit_source must be <catalog>.<database> of letters, digits and _, not {base!r}")
    return f"{base}.{source.view}"


# Silver keeps no copy_task: it would name this product's own loader, which the Airflow
# source already holds as runs and tries. Bronze keeps it (intent 20261204-airflow-silver-drop-copy-task).
_COPY = (("payload", "STRING"), ("first_copied_at", "TIMESTAMP"), ("loaded_at", "TIMESTAMP"))
_SCOPE = (("data_product", "STRING"), ("environment", "STRING"), ("workflow", "STRING"))
RUN_COLUMNS = (
    ("dag_run_id", "BIGINT"),
    ("dag_id", "STRING"),
    ("run_id", "STRING"),
    *_SCOPE,
    ("run_type", "STRING"),
    ("triggered_by", "STRING"),
    ("triggering_user", "STRING"),
    ("actor_type", "STRING"),
    ("state", "STRING"),
    ("failed", "BOOLEAN"),
    ("queued_at", "TIMESTAMP"),
    ("start_date", "TIMESTAMP"),
    ("end_date", "TIMESTAMP"),
    ("logical_date", "TIMESTAMP"),
    ("run_after", "TIMESTAMP"),
    ("data_interval_start", "TIMESTAMP"),
    ("data_interval_end", "TIMESTAMP"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP"),
    ("duration_seconds", "DOUBLE"),
    ("queue_seconds", "DOUBLE"),
    ("delay_seconds", "DOUBLE"),
    ("conf", "STRING"),
    ("conf_argument_names", "ARRAY<STRING>"),
    ("bundle_version", "STRING"),
    ("clear_number", "INT"),
    ("backfill_id", "BIGINT"),
    ("event_date", "DATE"),
    *_COPY,
)
ATTEMPT_COLUMNS = (
    ("dag_id", "STRING"),
    ("run_id", "STRING"),
    ("task_id", "STRING"),
    ("map_index", "INT"),
    ("try_number", "INT"),
    ("max_tries", "INT"),
    ("task_instance_id", "STRING"),
    ("source", "STRING"),
    *_SCOPE,
    ("state", "STRING"),
    ("attempted", "BOOLEAN"),
    ("failed", "BOOLEAN"),
    ("retried", "BOOLEAN"),
    ("start_date", "TIMESTAMP"),
    ("end_date", "TIMESTAMP"),
    ("queued_dttm", "TIMESTAMP"),
    ("scheduled_dttm", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP"),
    ("duration_seconds", "DOUBLE"),
    ("operator", "STRING"),
    ("custom_operator_name", "STRING"),
    ("task_display_name", "STRING"),
    ("pool", "STRING"),
    ("queue", "STRING"),
    ("priority_weight", "INT"),
    ("hostname", "STRING"),
    ("executor", "STRING"),
    ("retry_reason", "STRING"),
    ("event_date", "DATE"),
    *_COPY,
)
LOG_COLUMNS = (
    ("log_id", "BIGINT"),
    ("event_time", "TIMESTAMP"),
    ("event_date", "DATE"),
    ("event", "STRING"),
    ("event_category", "STRING"),
    ("dag_id", "STRING"),
    ("run_id", "STRING"),
    ("task_id", "STRING"),
    ("map_index", "INT"),
    ("try_number", "INT"),
    ("logical_date", "TIMESTAMP"),
    *_SCOPE,
    ("actor", "STRING"),
    ("actor_display_name", "STRING"),
    ("actor_type", "STRING"),
    ("command", "STRING"),
    ("extra", "STRING"),
    *_COPY,
)
SILVER_COLUMNS = {"airflow_dag_run": RUN_COLUMNS, "airflow_task_attempt": ATTEMPT_COLUMNS, "airflow_audit_log": LOG_COLUMNS}
# Natural keys (AR-16, AR-17): the merge matches on these only; event_date is never part of it.
SILVER_KEY_COLUMNS = {
    "airflow_dag_run": ("dag_run_id",),
    "airflow_task_attempt": ("dag_id", "run_id", "task_id", "map_index", "try_number"),
    "airflow_audit_log": ("log_id",),
}
# Upserted tables (latest version, AR-16) versus insert-only (AR-17).
UPSERT_TABLES = frozenset({"airflow_dag_run", "airflow_task_attempt"})
# Never changed by an update: the partition and the first copy time (AR-16).
WRITE_ONCE_COLUMNS = ("event_date", "first_copied_at")
# Columns silver no longer has: the silver run drops them from an existing table before it
# merges (AR-22), so code and table change in the same run.
RETIRED_SILVER_COLUMNS = {table: ("copy_task",) for table in SILVER_COLUMNS}


# --- Bronze (AR-3 to AR-5) ------------------------------------------------------------------


def _json_value(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("utf-8", "replace")
    if isinstance(value, datetime):
        return value.isoformat(sep=" ")
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def source_to_bronze(row: Mapping, source: Source, copied_at: datetime, loader: str) -> Optional[tuple]:
    """A view row as a bronze tuple, or ``None`` without an id or a whole-number ms value (AR-4)."""
    identifier = row.get(source.id_column)
    ms = to_int(row.get(source.ms_column))
    if identifier is None or not str(identifier).strip() or ms is None:
        return None
    try:
        event_time = ms_to_utc(ms)
    except OverflowError:
        return None
    payload = canonical_json({str(key): _json_value(value) for key, value in row.items()})
    return (str(identifier).strip(), event_time, payload, copied_at, loader)


# --- Scope and actors (AR-6 to AR-8) --------------------------------------------------------


@dataclass(frozen=True)
class DagScope:
    data_product: Optional[str]
    environment: Optional[str]
    workflow: Optional[str]


_DAG_ID = re.compile(r"(?P<product>[A-Za-z0-9_-]+?)-(?P<env>main|uat)-(?P<workflow>.+)")
ENVIRONMENTS = {"main": "prod", "uat": "uat"}


def parse_dag_id(dag_id: Any) -> DagScope:
    """``<product>-main|uat-<workflow>`` as (product, ``prod``/``uat``, workflow); other ids keep only the workflow (AR-6)."""
    text = _text(dag_id)
    if text is None:
        return DagScope(None, None, None)
    match = _DAG_ID.fullmatch(text)
    if not match:
        return DagScope(None, None, text)
    return DagScope(match["product"], ENVIRONMENTS[match["env"]], match["workflow"])


AIRFLOW_USERS = frozenset({"airflow", "default"})
SCHEDULED_RUN_TYPES = frozenset({"scheduled", "asset_triggered", "dataset_triggered"})
SCHEDULED_TRIGGERS = frozenset({"TIMETABLE", "ASSET", "DATASET"})


def log_actor(user: Any) -> str:
    """``platform_service`` for no user, ``airflow`` or ``default``; else ``audit_sql.actor_type`` (AR-8)."""
    text = _text(user)
    if text is None or text.lower() in AIRFLOW_USERS:
        return "platform_service"
    return actor_type(text)


def run_actor(run_type: Any, triggered_by: Any, user: Any) -> str:
    """``scheduler`` for scheduled and asset-triggered runs; else the triggering user's actor type (AR-7)."""
    if (_text(run_type) or "").lower() in SCHEDULED_RUN_TYPES or (_text(triggered_by) or "").upper() in SCHEDULED_TRIGGERS:
        return "scheduler"
    return log_actor(user)


# --- Redaction and arguments (AR-10, AR-11, AR-13) --------------------------------------------


def _text(value: Any) -> Optional[str]:
    if value is None or isinstance(value, (dict, list)):
        return None
    text = str(value).strip()
    return text or None


def _json(value: Any) -> Any:
    """Parsed JSON of a text value; the value itself when it's already parsed; ``None`` when it isn't JSON."""
    if isinstance(value, (dict, list)):
        return value
    if not isinstance(value, str):
        return None
    try:
        return json.loads(value)
    except ValueError:
        return None


def redact_conf(conf: Any) -> Optional[str]:
    """``conf`` as canonical JSON with secret-named keys' values ``***``; text that isn't JSON unchanged (AR-10)."""
    if conf is None:
        return None
    parsed = _json(conf)
    if parsed is None:
        return conf if isinstance(conf, str) else None
    return canonical_json(redact_secrets(parsed))


def conf_argument_names(conf: Any) -> list:
    """Sorted, distinct ``task.argument`` names under ``task_args``, plus other top-level keys; never values (AR-11)."""
    parsed = _json(conf)
    if not isinstance(parsed, dict):
        return []
    names = set()
    for key, value in parsed.items():
        if key == "task_args" and isinstance(value, dict):
            for task, arguments in value.items():
                if isinstance(arguments, dict):
                    names.update(f"{task}.{argument}" for argument in arguments)
        else:
            names.add(str(key))
    return sorted(names)


_FLAG = re.compile(r"--?([A-Za-z0-9][A-Za-z0-9_.-]*)")


def redact_command(tokens: Iterable) -> list:
    """Command tokens with the value after a secret-named flag, and secret-named ``key=value`` values, ``***`` (AR-13)."""
    result, hide_next = [], False
    for token in tokens:
        text = str(token)
        if hide_next:
            result.append(REDACTED)
            hide_next = False
            continue
        flag = _FLAG.fullmatch(text.split("=", 1)[0])
        name, separator, _ = text.partition("=")
        if flag and len(text) > 2 and text.startswith("--") and SECRET_KEY.search(flag.group(1)):
            if separator:
                result.append(f"{name}={REDACTED}")
            else:
                result.append(text)
                hide_next = True
            continue
        if separator and not text.startswith("-") and SECRET_KEY.search(name):
            result.append(f"{name}={REDACTED}")
            continue
        result.append(text)
    return result


def _command_tokens(value: Any) -> Optional[list]:
    if isinstance(value, list):
        return [str(item) for item in value]
    text = _text(value)
    if text is None:
        return None
    if text.startswith("["):
        # Airflow writes the command as a Python list's text: ['airflow', 'dags', ...]. literal_eval
        # only evaluates literals (no names, calls or attributes), so it can't run anything.
        try:
            parsed = ast.literal_eval(text)
        except (ValueError, SyntaxError, MemoryError, RecursionError):
            parsed = None
        if isinstance(parsed, list):
            return [str(item) for item in parsed]
    return text.split()


def log_command(extra: Any) -> Optional[str]:
    """``extra.full_command`` as one redacted line (AR-13), or ``None``."""
    parsed = _json(extra)
    if not isinstance(parsed, dict):
        return None
    tokens = _command_tokens(parsed.get("full_command"))
    return None if not tokens else " ".join(redact_command(tokens))


def redact_extra(extra: Any) -> Optional[str]:
    """``extra`` with secret-named keys and secret command values ``***`` (AR-13)."""
    if extra is None:
        return None
    parsed = _json(extra)
    if not isinstance(parsed, dict):
        return extra if isinstance(extra, str) else None
    redacted = redact_secrets(parsed)
    tokens = _command_tokens(parsed.get("full_command"))
    if tokens:
        redacted["full_command"] = redact_command(tokens)
    return canonical_json(redacted)


# --- Event categories (AR-12) -----------------------------------------------------------------

TASK_STATE_EVENTS = frozenset(
    {
        "running",
        "success",
        "failed",
        "up_for_retry",
        "up_for_reschedule",
        "skipped",
        "upstream_failed",
        "queued",
        "scheduled",
        "removed",
        "restarting",
        "deferred",
        "state mismatch",
        "heartbeat timeout",
    }
)
EVENT_CATEGORIES = ("task_state", "cli", "user_action")


def event_category(event: Any) -> Optional[str]:
    """``task_state``, ``cli`` or ``user_action`` (AR-12); ``None`` without an event."""
    text = (_text(event) or "").lower()
    if not text:
        return None
    if text in TASK_STATE_EVENTS or "timeout" in text:
        return "task_state"
    if text.startswith("cli_"):
        return "cli"
    return "user_action"


# --- Times (AR-9, AR-14) ----------------------------------------------------------------------


def seconds_between(start: Optional[datetime], end: Optional[datetime]) -> Optional[float]:
    """``end − start`` in seconds; ``None`` when either is missing or the result is negative (AR-9)."""
    if start is None or end is None:
        return None
    seconds = (end - start).total_seconds()
    return seconds if seconds >= 0 else None


def _first_date(*values: Optional[datetime]) -> Optional[date]:
    for value in values:
        if value is not None:
            return value.date()
    return None


def _times(data: Mapping, names: Iterable) -> dict:
    return {name: utc_naive(data.get(name)) for name in names}


def _float(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number and abs(number) != float("inf") else None


# --- Silver rows (AR-6 to AR-21) --------------------------------------------------------------


def _load(payload: Any) -> dict:
    parsed = _json(payload)
    return parsed if isinstance(parsed, dict) else {}


def _copy(data: dict, payload: Any, copied_at: Any) -> dict:
    return {
        "payload": canonical_json(payload) if isinstance(payload, str) else canonical_json(data),
        "first_copied_at": copied_at,
        "loaded_at": None,
    }


def _scope(dag_id: Any) -> dict:
    scope = parse_dag_id(dag_id)
    return {"data_product": scope.data_product, "environment": scope.environment, "workflow": scope.workflow}


RUN_TIMES = ("queued_at", "start_date", "end_date", "logical_date", "run_after", "data_interval_start", "data_interval_end", "created_at", "updated_at")
ATTEMPT_TIMES = ("start_date", "end_date", "queued_dttm", "scheduled_dttm", "updated_at")


def enrich_dag_run(identifier: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze run as a silver ``airflow_dag_run`` row (never raises on content)."""
    data = _load(payload)
    times = _times(data, RUN_TIMES)
    state = _text(data.get("state"))
    user = _text(data.get("triggering_user_name"))
    row = {
        "dag_run_id": to_int(data.get("id")) if to_int(data.get("id")) is not None else to_int(identifier),
        "dag_id": _text(data.get("dag_id")),
        "run_id": _text(data.get("run_id")),
        **_scope(data.get("dag_id")),
        "run_type": _text(data.get("run_type")),
        "triggered_by": _text(data.get("triggered_by")),
        "triggering_user": user,
        "actor_type": run_actor(data.get("run_type"), data.get("triggered_by"), user),
        "state": state,
        "failed": state == "failed",
        **times,
        "duration_seconds": seconds_between(times["start_date"], times["end_date"]),
        "queue_seconds": seconds_between(times["queued_at"], times["start_date"]),
        "delay_seconds": seconds_between(times["run_after"], times["start_date"]),
        "conf": redact_conf(data.get("conf")),
        "conf_argument_names": conf_argument_names(data.get("conf")),
        "bundle_version": _text(data.get("bundle_version")),
        "clear_number": to_int(data.get("clear_number")),
        "backfill_id": to_int(data.get("backfill_id")),
        "event_date": _first_date(times["run_after"], times["logical_date"], times["created_at"], times["updated_at"], utc_naive(event_time)),
    }
    row.update(_copy(data, payload, copied_at))
    return row


def _attempt(source_name: str, id_column: str, identifier: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    data = _load(payload)
    times = _times(data, ATTEMPT_TIMES)
    state = _text(data.get("state"))
    try_number = to_int(data.get("try_number"))
    duration = _float(data.get("duration"))
    row = {
        "dag_id": _text(data.get("dag_id")),
        "run_id": _text(data.get("run_id")),
        "task_id": _text(data.get("task_id")),
        "map_index": to_int(data.get("map_index")),
        "try_number": try_number,
        "max_tries": to_int(data.get("max_tries")),
        "task_instance_id": _text(data.get(id_column)) or _text(identifier),
        "source": source_name,
        **_scope(data.get("dag_id")),
        "state": state,
        "attempted": try_number is not None and try_number > 0,
        "failed": state == "failed",
        "retried": try_number is not None and try_number > 1,
        **times,
        "duration_seconds": duration if duration is not None and duration >= 0 else seconds_between(times["start_date"], times["end_date"]),
        **{name: _text(data.get(name)) for name in ("operator", "custom_operator_name", "task_display_name", "pool", "queue", "hostname", "executor", "retry_reason")},
        "priority_weight": to_int(data.get("priority_weight")),
        "event_date": _first_date(times["scheduled_dttm"], times["queued_dttm"], times["start_date"], times["updated_at"], utc_naive(event_time)),
    }
    row.update(_copy(data, payload, copied_at))
    return row


def enrich_task_instance(identifier: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze current task instance as a silver ``airflow_task_attempt`` row (``source`` ``current``)."""
    return _attempt("current", "id", identifier, event_time, payload, copied_at, copy_task)


def enrich_task_history(identifier: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze earlier try as a silver ``airflow_task_attempt`` row (``source`` ``history``)."""
    return _attempt("history", "task_instance_id", identifier, event_time, payload, copied_at, copy_task)


def enrich_audit_log(identifier: Any, event_time: datetime, payload: Any, copied_at: Any, copy_task: Any) -> dict:
    """A bronze audit log row as a silver ``airflow_audit_log`` row (never raises on content)."""
    data = _load(payload)
    when = utc_naive(data.get("dttm")) or utc_naive(event_time)
    owner = _text(data.get("owner"))
    row = {
        "log_id": to_int(data.get("id")) if to_int(data.get("id")) is not None else to_int(identifier),
        "event_time": when,
        "event_date": when.date() if when else None,
        "event": _text(data.get("event")),
        "event_category": event_category(data.get("event")),
        "dag_id": _text(data.get("dag_id")),
        "run_id": _text(data.get("run_id")),
        "task_id": _text(data.get("task_id")),
        "map_index": to_int(data.get("map_index")),
        "try_number": to_int(data.get("try_number")),
        "logical_date": utc_naive(data.get("logical_date")),
        **(_scope(data.get("dag_id")) if _text(data.get("dag_id")) else {"data_product": None, "environment": None, "workflow": None}),
        "actor": owner,
        "actor_display_name": _text(data.get("owner_display_name")),
        "actor_type": log_actor(owner),
        "command": log_command(data.get("extra")),
        "extra": redact_extra(data.get("extra")),
    }
    row.update(_copy(data, payload, copied_at))
    return row


ENRICHERS: dict = {
    "dag_run": enrich_dag_run,
    "task_instance": enrich_task_instance,
    "task_history": enrich_task_history,
    "audit_log": enrich_audit_log,
}


def enrich(source: Source, row: Mapping) -> dict:
    """A bronze row (Spark ``Row`` or dict) enriched with its source's rules."""
    enricher: Callable = ENRICHERS[source.name]
    return enricher(row[source.id_column], row["event_time"], row["payload"], row["copied_at"], row["copy_task"])


# --- Latest version (AR-15, AR-16) ------------------------------------------------------------


def newer(incoming: Optional[datetime], existing: Optional[datetime]) -> bool:
    """Whether a version with ``incoming`` ``updated_at`` replaces one with ``existing`` (AR-16)."""
    if existing is None:
        return True
    return incoming is not None and incoming > existing


def latest_per_key(rows: Iterable, key_columns: Iterable, order_column: str = "updated_at") -> list:
    """One row per key: the greatest ``order_column`` (ties and missing values: the later row), in first-seen key order (AR-15)."""
    keys = tuple(key_columns)
    chosen: dict = {}
    for row in rows:
        key = tuple(row.get(name) for name in keys)
        current = chosen.get(key)
        incoming, existing = row.get(order_column), None if current is None else current.get(order_column)
        if current is None or newer(incoming, existing) or incoming == existing:
            chosen[key] = row
    return list(chosen.values())


def first_per_key(rows: Iterable, key_columns: Iterable) -> list:
    """One row per key: the first one seen (AR-15, the audit log)."""
    keys = tuple(key_columns)
    chosen: dict = {}
    for row in rows:
        chosen.setdefault(tuple(row.get(name) for name in keys), row)
    return list(chosen.values())


def complete(row: Mapping, table: str) -> bool:
    """Whether a silver row has its key and ``event_date`` (rows without them are skipped and counted, AR-14)."""
    return row.get("event_date") is not None and all(row.get(name) is not None for name in SILVER_KEY_COLUMNS[table])


def iter_sources(names: Optional[list] = None) -> Iterator[Source]:
    """The sources in their fixed order, optionally restricted to ``names``."""
    for source in SOURCES:
        if names is None or source.name in names:
            yield source


def silver_row(source_name: str, row: Any) -> Optional[dict]:
    """One bronze row (Spark ``Row`` or mapping) of a source as its silver row, or None without key or ``event_date`` (the silver UDF body)."""
    source = SOURCES_BY_NAME[source_name]
    enriched = enrich(source, row)
    return enriched if complete(enriched, source.silver_table) else None
