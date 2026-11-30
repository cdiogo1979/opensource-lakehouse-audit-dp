"""Property-based tests of the Airflow audit logic (PBT table in the functional design's domain entities)."""

import json
import os
from datetime import datetime, timedelta

from hypothesis import given, settings, seed, strategies as st

from notebooks.common import airflow_audit as aa
from notebooks.common.audit_sql import SECRET_KEY

HYPOTHESIS_SEED = int(os.environ.get("HYPOTHESIS_SEED", "0"))
NOW = datetime(2026, 11, 30, 14, 0)
names = st.from_regex(r"[a-z][a-z0-9_]{0,10}", fullmatch=True)
products = st.from_regex(r"[a-z][a-z0-9_]{0,8}(-[a-z0-9_]{1,6})?", fullmatch=True).filter(lambda p: "-main" not in p and "-uat" not in p)
workflows = st.from_regex(r"[a-z0-9_][a-z0-9_-]{0,15}", fullmatch=True)
json_values = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(-(10**6), 10**6), st.text(max_size=8)),
    lambda inner: st.one_of(st.lists(inner, max_size=3), st.dictionaries(st.one_of(names, st.sampled_from(["password", "api_token", "Secret", "access_key"])), inner, max_size=4)),
    max_leaves=10,
)
times = st.datetimes(min_value=datetime(2020, 1, 1), max_value=datetime(2030, 1, 1))


def all_pairs(value, path=()):
    if isinstance(value, dict):
        for key, item in value.items():
            yield path + (key,), item
            yield from all_pairs(item, path + (key,))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from all_pairs(item, path + (index,))


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(products, st.sampled_from(["main", "uat"]), workflows)
def test_dag_id_round_trip(product, env, workflow):
    scope = aa.parse_dag_id(f"{product}-{env}-{workflow}")
    assert (scope.data_product, scope.environment, scope.workflow) == (product, {"main": "prod", "uat": "uat"}[env], workflow)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.text(max_size=30).filter(lambda t: "-main-" not in t and "-uat-" not in t))
def test_ids_without_markers_keep_only_the_workflow(text):
    scope = aa.parse_dag_id(text)
    assert scope.data_product is None and scope.environment is None and scope.workflow == (text.strip() or None)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(st.dictionaries(names, json_values, max_size=5))
def test_conf_redaction_is_idempotent_and_hides_only_secret_keys(conf):
    once = aa.redact_conf(json.dumps(conf))
    assert aa.redact_conf(once) == once
    redacted = json.loads(once)
    for path, value in all_pairs(redacted):
        key = path[-1]
        if isinstance(key, str) and SECRET_KEY.search(key):
            assert value == "***"
    for path, value in all_pairs(conf):
        if not any(isinstance(part, str) and SECRET_KEY.search(part) for part in path) and not isinstance(value, (dict, list)):
            node = redacted
            for part in path:
                node = node[part]
            assert node == value


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(st.one_of(st.dictionaries(st.one_of(names, st.just("task_args")), json_values, max_size=5), json_values, st.text(max_size=20)))
def test_argument_names_are_sorted_distinct_key_paths(conf):
    text = conf if isinstance(conf, str) else json.dumps(conf)
    result = aa.conf_argument_names(text)
    assert result == sorted(set(result))
    parsed = aa._json(text)
    for name in result:
        if isinstance(parsed, dict) and name in parsed:
            continue
        task, _, argument = name.partition(".")
        assert isinstance(parsed, dict) and argument in parsed["task_args"][task]


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(st.lists(st.one_of(names, st.sampled_from(["--password", "--token", "--username", "--db-secret", "-p"]), st.text(max_size=6)), max_size=12))
def test_command_redaction_is_idempotent_and_hides_values_after_secret_flags(tokens):
    once = aa.redact_command(tokens)
    assert aa.redact_command(once) == once and len(once) == len(tokens)
    # A secret flag left visible is followed by ***. (A flag that was itself a secret flag's
    # value, as in `--password --password a`, is hidden instead: CLI parsing reads it as the value.)
    for index, token in enumerate(once[:-1]):
        if token in ("--password", "--token", "--db-secret"):
            assert once[index + 1] == "***"
    assert all(original == kept or kept.endswith("***") for original, kept in zip(tokens, once))


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(st.lists(st.tuples(st.integers(0, 4), st.one_of(st.none(), times)), max_size=20))
def test_latest_per_key_keeps_one_newest_row_per_key(pairs):
    rows = [{"k": key, "updated_at": when, "i": index} for index, (key, when) in enumerate(pairs)]
    kept = aa.latest_per_key(rows, ["k"])
    assert sorted(row["k"] for row in kept) == sorted({row["k"] for row in rows})
    for row in kept:
        dated = [other["updated_at"] for other in rows if other["k"] == row["k"] and other["updated_at"] is not None]
        if dated:
            assert row["updated_at"] == max(dated)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=200, deadline=None)
@given(st.one_of(st.none(), times), st.one_of(st.none(), times))
def test_newer_is_antisymmetric_and_durations_never_negative(first, second):
    if first is not None and second is not None and first != second:
        assert aa.newer(first, second) != aa.newer(second, first)
    seconds = aa.seconds_between(first, second)
    assert seconds is None or seconds >= 0
    assert (seconds is None) == (first is None or second is None or second < first)


@seed(HYPOTHESIS_SEED)
@settings(max_examples=300, deadline=None)
@given(
    st.one_of(
        st.dictionaries(st.sampled_from(["id", "dag_id", "state", "try_number", "conf", "extra", "dttm", "run_after", "duration", "updated_at", "owner"]), json_values, max_size=8).map(json.dumps),
        st.text(max_size=30),
    )
)
def test_enrichers_never_raise(payload):
    for enricher in aa.ENRICHERS.values():
        row = enricher("1", NOW, payload, NOW - timedelta(minutes=1), "x")
        assert row["event_date"] is not None
