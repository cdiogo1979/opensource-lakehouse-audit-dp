# Code Summary — `airflow`

## Created
| File | Purpose |
|---|---|
| `notebooks/common/airflow_audit.py` | Sources and contracts, `source_to_bronze`, `parse_dag_id`, `run_actor`/`log_actor`, `redact_conf`, `conf_argument_names`, `redact_command`/`log_command`/`redact_extra`, `event_category`, `seconds_between`, the four enrichers, `latest_per_key`, `first_per_key`, `newer`, `complete` |
| `notebooks/workload/airflow/deploy/deploy_bronze_tables.py` | Four bronze tables (Polaris notebook, Airflow contracts) |
| `notebooks/workload/airflow/bronze/bronze_ingestion.py` | Pull per source on its change column (`updated_at_ms`, `dttm_ms`) from watermark − lookback |
| `notebooks/workload/airflow/silver/silver_processing.py` | `availableNow` stream per source; chunk → enrich → drop incomplete → latest per key → MERGE (upsert, or insert-only for the log); checkpoints `<checkpoint_path>/airflow/<source>` |
| `workflows/airflow/airflow_audit.json`, `airflow_deploy.json` | :35 bronze → silver; manual deploy |
| `materialized_views/airflow/*.sql` | Four gold views, :45 |
| `tests/airflow/` | `airflow_testing.py` (loader), `conftest.py`, `test_airflow_audit.py` (52), `test_airflow_audit_properties.py` (8), `test_airflow_notebooks.py`, `test_airflow_workflows_and_views.py` |

## Modified
`configs/{dev,uat,prod}.yml` (`airflow_audit_source`), `README.md`, `AGENTS.md`.

## Decisions taken in code
- **Checkpoints per source**, not per silver table, because two streams feed `airflow_task_attempt`. `AGENTS.md` requires a subpath per stream; the deviation from the `<target_table>` naming is documented.
- **Test loader in `tests/airflow/airflow_testing.py`**, not `conftest`. `from conftest import …` would resolve to the first subproject's `conftest`.
- **`full_command` parsing** uses `ast.literal_eval`, which evaluates literals only. Airflow writes the command as a Python list's text, and a test checks that a non-literal is left as text.
- **Redaction** relies on the shared `SECRET_KEY` pattern (password, secret, token, access key, credential, private key), as in StarRocks and Polaris. `api_key=` isn't matched by that shared pattern; widening it would change all sources, so it's a follow-up rather than part of this intent.

## Checks run
- **pytest:** 434 passed (the whole repository).
- **Static checks:** ruff, black, flake8 and bandit are clean, run as `python3 -m …`. `scripts/code_quality.sh` failed only because the PATH holds a broken virtualenv's `black`/`flake8`/`bandit`, which is unrelated to this code.
- **Workflow validator:** the platform's `lakehouse_dags.validate .` reports `OK: 6 workflow(s), 13 materialized view(s)`.
- **Only checkable live (uat Build and Test):**
  - the Spark `MERGE … UPDATE SET t.col = s.col` syntax with Iceberg;
  - the StarRocks MV syntax (`array_join`, `group_concat … ORDER BY … SEPARATOR` in a joined async MV).
