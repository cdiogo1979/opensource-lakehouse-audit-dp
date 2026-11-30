# Code Summary — `polaris` (catalog-audit)

| Change | Files |
|---|---|
| Created | `notebooks/common/polaris_audit.py`; `notebooks/workload/polaris/{deploy/deploy_bronze_tables.py, bronze/bronze_ingestion.py, silver/silver_processing.py}`; `workflows/polaris/{polaris_audit.json, polaris_deploy.json}`; `materialized_views/polaris/mv_polaris_{table_read_day, table_write_day, catalog_change, principal_day}.sql`; `tests/polaris/{conftest.py, test_polaris_audit.py, test_polaris_audit_properties.py, test_polaris_notebooks.py, test_polaris_workflows_and_views.py}` |
| Modified | `configs/{dev,uat,prod}.yml` (`polaris_audit_source`); `README.md`; `AGENTS.md` |

## Verification (code stage)
| Check | Result |
|---|---|
| `pytest` | 347 passed (86 new) |
| `scripts/code_quality.sh all` (Ruff, Black, Flake8, Bandit) | PASS |
| `lakehouse-validate-workflows .` | not available locally; runs in CI (`audit_cd`) |

## Deviations and decisions (DOC-02)
- `_json_value` checks `Decimal` explicitly (an `int` has `is_integer` on this Python).
- Silver column lists built with tuple unpacking (Black and Flake8 disagree on wrapped `+`).
- View comments carry no `;` (platform file rule).
- Tests load the polaris notebooks by path under unique module names; AGENTS.md documents it.
