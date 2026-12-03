"""DataFrame helpers for the silver jobs: Python enrichment as UDFs, deduplication by window, MERGE.

Jobs stay in the DataFrame API: a micro-batch is never collected to the driver. Logic that
only Python expresses (the shared audit modules) runs as a Python UDF that returns a struct
with the silver columns. Spark's Python workers import this package: through ``PYTHONPATH``
in Airflow, and through ``job_runtime.ship_package`` in Jupyter.
"""

from __future__ import annotations

from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

MIN_TIME = "TIMESTAMP'0001-01-01 00:00:00'"


def struct_ddl(columns: Iterable) -> str:
    """``struct<`name`:TYPE,...>`` for ``(name, type)`` pairs (a UDF return type)."""
    return "struct<" + ",".join(f"`{name}`:{kind}" for name, kind in columns) + ">"


def row_mapping(row: Any) -> Mapping:
    """A Spark ``Row`` (or a mapping) as a dict."""
    return row.asDict(recursive=False) if hasattr(row, "asDict") else dict(row)


def single_row(function: Callable[[Mapping], Optional[Mapping]], columns: Sequence) -> Callable:
    """A UDF body: one input row (a struct) to one output dict with exactly ``columns`` (or None)."""
    names = [name for name, _ in columns]

    def apply(row: Any) -> Optional[dict]:
        if row is None:
            return None
        result = function(row_mapping(row))
        return None if result is None else {name: result.get(name) for name in names}

    return apply


def many_rows(function: Callable[[Mapping], Iterable[Mapping]], columns: Sequence) -> Callable:
    """A UDF body: one input row to a list of output dicts with exactly ``columns``."""
    names = [name for name, _ in columns]

    def apply(row: Any) -> list:
        if row is None:
            return []
        return [{name: result.get(name) for name in names} for result in function(row_mapping(row))]

    return apply


def enrich(frame: Any, input_columns: Sequence[str], function: Callable, columns: Sequence, many: bool = False) -> Any:
    """``frame`` with a Python ``function`` applied to each row: its output columns (one row, or exploded)."""
    from pyspark.sql import functions as F

    kind = f"array<{struct_ddl(columns)}>" if many else struct_ddl(columns)
    body = many_rows(function, columns) if many else single_row(function, columns)
    udf = F.udf(body, kind)
    result = frame.select(udf(F.struct(*input_columns)).alias("_enriched"))
    if many:
        return result.select(F.explode("_enriched").alias("_row")).select("_row.*")
    return result.where("_enriched IS NOT NULL").select("_enriched.*")


def sort_column(expression: str) -> Any:
    """``"<column> ASC|DESC [NULLS FIRST|LAST]"`` as a Spark sort column (nulls last by default)."""
    from pyspark.sql import functions as F

    parts = expression.split()
    column, direction = F.col(parts[0]), (parts[1].upper() if len(parts) > 1 else "ASC")
    nulls_first = len(parts) > 3 and parts[3].upper() == "FIRST"
    if direction == "DESC":
        return column.desc_nulls_first() if nulls_first else column.desc_nulls_last()
    return column.asc_nulls_first() if nulls_first else column.asc_nulls_last()


def first_per_key(frame: Any, keys: Sequence[str], order: Sequence[str]) -> Any:
    """One row per key: the first by ``order`` (SQL sort expressions, for example ``first_copied_at ASC NULLS LAST``)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy(*keys).orderBy(*[sort_column(expression) for expression in order])
    return frame.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").drop("_rank")


def merge(frame: Any, view: str, statement: str) -> None:
    """MERGE ``frame`` through the temporary view ``view`` (the statement names it as its source)."""
    frame.createOrReplaceTempView(view)
    frame.sparkSession.sql(statement)


def apply_udf(frame: Any, input_columns: Sequence[str], function: Callable, return_type: str, name: str = "_r") -> Any:
    """``frame`` reduced to one column ``name``: ``function`` (importable, takes a ``Row``) applied as a Python UDF."""
    from pyspark.sql import functions as F

    return frame.select(F.udf(function, return_type)(F.struct(*input_columns)).alias(name))


def time_literal(value: Any) -> str:
    """A Spark SQL timestamp literal (UTC session)."""
    return f"TIMESTAMP '{value.strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def with_loaded_at(frame: Any, columns: Sequence, loaded_at: Any) -> Any:
    """``frame`` with exactly ``columns`` in order, ``loaded_at`` set to this batch's time."""
    return frame.selectExpr(*[time_literal(loaded_at) + " AS loaded_at" if name == "loaded_at" else f"`{name}`" for name, _ in columns])


def stream_rows(query: Any) -> Optional[int]:
    """Rows a finished streaming query read, from Spark's own progress metrics (no extra job)."""
    progress = [p for p in (getattr(query, "recentProgress", None) or []) if isinstance(p, Mapping)]
    return sum(int(p.get("numInputRows") or 0) for p in progress) if progress else None
