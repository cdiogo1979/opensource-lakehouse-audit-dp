"""The audit semantic models: one Apache Ossie document per source over its silver and gold tables.

Checked against the pinned schema (``semantic_models/ossie-schema.json``) and against the table definitions
in ``notebooks/common``: every modelled table and column exists, keys are the tables' merge keys, and raw
text columns stay out of the models. The full Ossie validator (SQL parsing, references) is run by hand, see
the README.
"""

import json
import re
import sys
from pathlib import Path

import jsonschema
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
for path in (ROOT, ROOT / "notebooks" / "common"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import airflow_audit  # noqa: E402
import audit_sql  # noqa: E402
import lineage_audit  # noqa: E402
import polaris_audit  # noqa: E402

SCHEMA = json.loads((ROOT / "semantic_models" / "ossie-schema.json").read_text())
PROD = yaml.safe_load((ROOT / "configs" / "prod.yml").read_text())
PREFIX = f"{PROD['catalog_name']}.{PROD['database_name']}"
EXCLUDED = ("payload", "sql_text", "sql", "conf", "command", "extra", "properties", "metadata", "filter_expression")
COPY = ("first_copied_at", "loaded_at", "copy_task", "source_loaded_at")
SPARK_TYPES = {"STRING": "String", "BOOLEAN": "Boolean", "DATE": "Date", "TIMESTAMP": "DateTime", "BIGINT": "Integer", "INT": "Integer", "DOUBLE": "Float"}


def without_partition(keys):
    return [key for key in keys if key != "event_date"]


# Per model: table -> (columns, primary key), from the code that creates the tables.
TABLES = {
    "starrocks": {
        "starrocks_audit_event": (audit_sql.SILVER_EVENT_COLUMNS, without_partition(audit_sql.EVENT_KEY_COLUMNS)),
        "starrocks_audit_table_access": (audit_sql.TABLE_ACCESS_COLUMNS, without_partition(audit_sql.TABLE_ACCESS_KEY_COLUMNS)),
    },
    "polaris": {f"polaris_{name}": (polaris_audit.SILVER_COLUMNS[name], without_partition(polaris_audit.SILVER_KEY_COLUMNS[name])) for name in polaris_audit.SILVER_COLUMNS},
    "airflow": {name: (airflow_audit.SILVER_COLUMNS[name], list(airflow_audit.SILVER_KEY_COLUMNS[name])) for name in airflow_audit.SILVER_COLUMNS},
    "lineage": {
        **{name: (lineage_audit.SILVER_COLUMNS[name], list(lineage_audit.SILVER_KEY_COLUMNS[name])) for name in lineage_audit.SILVER_COLUMNS},
        **{name: (lineage_audit.GOLD_COLUMNS[name], list(lineage_audit.GOLD_KEY_COLUMNS[name])) for name in lineage_audit.GOLD_COLUMNS},
    },
}
MODELS = {project: yaml.safe_load((ROOT / "semantic_models" / project / f"{project}.yml").read_text()) for project in TABLES}


def datasets(project):
    return {dataset["name"]: dataset for dataset in MODELS[project]["datasets"]}


def sql_texts(model):
    """Every SQL text of a model: metric expressions and example queries."""
    texts = [example for example in model["ai_context"]["examples"]]
    for dataset in model["datasets"]:
        texts += [metric["expression"]["sql"] for metric in dataset.get("metrics", [])]
    return texts


def test_there_is_one_model_per_subproject():
    folders = {path.name for path in (ROOT / "semantic_models").iterdir() if path.is_dir()}
    assert folders == set(TABLES)


@pytest.mark.parametrize("project", sorted(TABLES))
def test_the_model_is_a_valid_ossie_document(project):
    jsonschema.Draft202012Validator(SCHEMA).validate(MODELS[project])
    assert MODELS[project]["version"] == SCHEMA["properties"]["version"]["const"]
    assert MODELS[project]["name"] == f"audit_{project}"


@pytest.mark.parametrize("project", sorted(TABLES))
def test_datasets_are_the_subprojects_tables_with_their_keys(project):
    assert set(datasets(project)) == set(TABLES[project])
    for name, dataset in datasets(project).items():
        assert dataset["source"] == f"{PREFIX}.{name}"
        assert dataset["primary_key"] == TABLES[project][name][1], name


@pytest.mark.parametrize("project", sorted(TABLES))
def test_fields_are_the_tables_columns_without_raw_text(project):
    for name, dataset in datasets(project).items():
        columns = [(column, spark) for column, spark in TABLES[project][name][0] if column not in EXCLUDED]
        assert [field["name"] for field in dataset["fields"]] == [column for column, _ in columns], name
        for field, (column, spark) in zip(dataset["fields"], columns):
            assert field["expression"] == {"sql": column}
            assert field["datatype"] == ("Opaque" if spark.startswith("ARRAY") else SPARK_TYPES[spark]), (name, column)
            assert field.get("display_name") and field.get("description"), (name, column)
            if column in COPY:
                assert field["extended_metadata"]["hidden"] is True, (name, column)


@pytest.mark.parametrize("project", sorted(TABLES))
def test_no_sql_reads_raw_text_columns(project):
    for text in sql_texts(MODELS[project]):
        for column in EXCLUDED:
            assert not re.search(rf"\b{column}\b", text), (column, text)


@pytest.mark.parametrize("project", sorted(TABLES))
def test_relationships_join_declared_fields_to_a_key(project):
    by_name = datasets(project)
    for relationship in MODELS[project].get("relationships", []):
        source, target = by_name[relationship["from"]], by_name[relationship["to"]]
        assert set(relationship["from_columns"]) <= {field["name"] for field in source["fields"]}, relationship["name"]
        keys = [target["primary_key"], *target.get("unique_keys", [])]
        assert relationship["to_columns"] in keys, relationship["name"]


@pytest.mark.parametrize("project", sorted(TABLES))
def test_metrics_are_unique_and_grouped(project):
    metrics = [metric for dataset in MODELS[project]["datasets"] for metric in dataset.get("metrics", [])]
    assert metrics
    assert len({metric["name"] for metric in metrics}) == len(metrics)
    assert all(metric["extended_metadata"]["group_labels"] for metric in metrics)


@pytest.mark.parametrize("project", sorted(TABLES))
def test_examples_read_only_the_models_tables(project):
    sources = {dataset["source"] for dataset in MODELS[project]["datasets"]}
    examples = MODELS[project]["ai_context"]["examples"]
    assert len(examples) >= 5
    for example in examples:
        tables = re.findall(r"(?:FROM|JOIN)\s+([\w.]+\.\w+)", example)
        assert tables and set(tables) <= sources, example
