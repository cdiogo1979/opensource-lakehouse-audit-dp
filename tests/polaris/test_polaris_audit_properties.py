"""Property-based tests of the Polaris audit logic (PBT-02, -03, -07, -08, -09; PBT-01 table in the functional design)."""

import json
import re
from datetime import datetime

from hypothesis import given, settings, seed, strategies as st

from conftest import HYPOTHESIS_SEED
from notebooks.common import audit_sql
from notebooks.common import polaris_audit as pa

NOW = datetime(2026, 11, 26, 15, 0)
columns = st.from_regex(r"[a-z_][a-z0-9_]{0,12}", fullmatch=True)
literals = st.one_of(
    st.integers(-(10**9), 10**9).map(str),
    st.floats(allow_nan=False, allow_infinity=False, width=32).map(lambda v: repr(float(v))).filter(lambda t: "inf" not in t and "nan" not in t),
    st.text(st.characters(blacklist_characters='"\\\x00', blacklist_categories=("Cs",)), max_size=12).map(lambda t: f'"{t}"'),
    st.sampled_from(['"(hash-468331c9)"', '"(date-today)"', '"(date-1-days-from-now)"']),
)
comparisons = st.builds(lambda c, op, v: f'ref(name="{c}") {op} {v}', columns, st.sampled_from(["==", "!=", "<", "<=", ">", ">="]), literals)
in_lists = st.builds(lambda c, neg, vs: f'ref(name="{c}") {"not in" if neg else "in"} ({", ".join(vs)})', columns, st.booleans(), st.lists(literals, min_size=1, max_size=4))
terms = st.one_of(comparisons, in_lists, columns.map(lambda c: f'not_null(ref(name="{c}"))'), st.just("true"))
expressions = st.recursive(terms, lambda inner: st.builds(lambda a, op, b: f"({a} {op} {b})", inner, st.sampled_from(["and", "or"]), inner), max_leaves=6)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(expressions)
def test_masked_filters_keep_column_references_and_lose_every_literal(expression):
    masked = pa.mask_filter(expression)
    assert re.findall(r'ref\(name="([^"]*)"\)', masked) == re.findall(r'ref\(name="([^"]*)"\)', expression)
    without_refs = re.sub(r'ref\(name="[^"]*"\)', "", masked)
    assert '"' not in without_refs and "'" not in without_refs
    assert not re.search(r"(?<![A-Za-z0-9_])[+-]?\d", without_refs)
    assert pa.mask_filter(masked) == masked


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.text(max_size=80))
def test_mask_filter_is_total_and_idempotent_on_any_text(text):
    masked = pa.mask_filter(text)
    assert isinstance(masked, str) and pa.mask_filter(masked) == masked


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.integers(min_value=0, max_value=253402300799999))
def test_millisecond_times_round_trip(ms):
    assert pa.utc_to_ms(pa.ms_to_utc(ms)) == ms


json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(-(10**12), 10**12), st.text(max_size=10)),
    lambda inner: st.one_of(st.lists(inner, max_size=3), st.dictionaries(st.text(max_size=8), inner, max_size=3)),
    max_leaves=8,
)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.sampled_from(pa.SOURCES), st.text(min_size=1, max_size=20).filter(lambda t: t.strip()), st.integers(0, 253402300799999), st.dictionaries(st.text(max_size=12), json_values, max_size=6))
def test_bronze_then_silver_keeps_the_id_and_time_and_never_raises(source, identifier, ms, extra):
    row = {**extra, source.id_column: identifier, "timestamp_ms": ms}
    bronze = pa.source_to_bronze(row, source, NOW, "bronze_ingestion")
    assert bronze is not None and bronze[0] == identifier.strip() and pa.utc_to_ms(bronze[1]) == ms
    silver = pa.enrich(source, dict(zip((source.id_column, "event_time", "payload", "copied_at", "copy_task"), bronze)))
    assert silver[source.id_column] == identifier.strip() and silver["event_time"] == bronze[1] and silver["event_date"] == bronze[1].date()
    assert set(silver) == {name for name, _ in pa.SILVER_COLUMNS[source.name]}
    assert silver["actor_type"] in audit_sql.ACTOR_TYPES


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.one_of(st.none(), st.text(max_size=40)))
def test_event_types_split_totally_and_round_trip(event_type):
    phase, operation = pa.split_event_type(event_type)
    assert pa.operation_category(operation) in pa.OPERATION_CATEGORIES
    if phase is not None:
        assert f"{phase.upper()}_{operation}" == event_type.strip()


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.one_of(st.none(), st.text(max_size=30)))
def test_the_actor_rule_is_audit_sql_after_the_service_account_prefix(principal):
    stripped = None if principal is None else principal.strip()
    if stripped and stripped.lower().startswith("service-account-"):
        stripped = stripped[len("service-account-") :]
    assert pa.polaris_actor_type(principal) == audit_sql.actor_type(stripped or None)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(json_values)
def test_redaction_is_idempotent_and_hides_every_secret_named_value(value):
    once = pa.redact_secrets(value)
    assert pa.redact_secrets(once) == once

    def check(item):
        if isinstance(item, dict):
            for key, inner in item.items():
                assert inner == pa.REDACTED if audit_sql.SECRET_KEY.search(str(key)) else True
                check(inner)
        elif isinstance(item, list):
            for inner in item:
                check(inner)

    check(once)
    json.dumps(once)
