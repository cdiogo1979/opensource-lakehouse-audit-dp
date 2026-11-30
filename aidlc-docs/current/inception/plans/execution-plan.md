# Execution Plan — Airflow Job Audit

Intent `20261130-airflow-job-audit`. Inputs: [requirements.md](../requirements/requirements.md) (approved 2026-11-30), canonical `knowledge/opensource-lakehouse/`, `knowledge/polaris/` (the pattern followed). Approved under the user's standing instruction ("consider recommended actions approved") with the requirements approval.

## Scope and impact
- New subproject `airflow` (bronze for four sources, silver for three tables with latest-version upserts for runs and attempts, four gold views, two workflows, tests, docs); shared logic in a new `notebooks/common/airflow_audit.py` reusing `audit_sql`.
- Paired platform intent (`opensource-lakehouse-infra`): views, TLS-only login, catalog `airflow_audit`, grants, network path, Airflow upgrade procedure.
- Risk: Medium (new upsert pattern in silver; platform change on Airflow's database). Rollback: revert; tables and views are new.

## Stages
| Stage | Decision | Rationale |
|---|---|---|
| User Stories | SKIP | Personas are the audit groups |
| Application Design | EXECUTE | New subproject and contract (AD-1 views), new silver merge pattern |
| Units Generation | SKIP | One unit `airflow` |
| Functional Design | EXECUTE | Mapping, DAG-id parsing, actors, upsert rules, gold aggregates; PBT-01 |
| NFR Requirements, NFR Design | SKIP | Resiliency off; security applied in design and code |
| Infrastructure Design | SKIP | Platform side in the paired intent |
| Code Generation, Build and Test | EXECUTE | Local tests, then uat and production |
| Deploy | EXECUTE | PRs uat → main, deploy order |

## Canonical Knowledge Impact Inventory
| Path | Action | Reason |
|---|---|---|
| `knowledge/opensource-lakehouse/application-design.md` | UPDATE | Third subproject, platform contract row, config key |
| `knowledge/airflow/application-design.md` | CREATE | New subproject |
| `knowledge/airflow/functional-design/job-audit.md` | CREATE | New component `job-audit` |
| `knowledge/starrocks/…`, `knowledge/polaris/…` | RETAIN | Unchanged |

## Sequence
Application Design (here) → paired platform intent (exposure) → Functional Design, Code Generation (here) → uat → main.
