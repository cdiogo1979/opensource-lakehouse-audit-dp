# Build and Test Summary — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Code: PR #6 (merged into `uat` 2026-11-30 08:58Z). Platform: `opensource-lakehouse-infra` PR #2 (merged into `main` 2026-11-30 08:58Z; its own Build and Test passed).

## Local
| Check | Result |
|---|---|
| `pytest` | 347 passed (86 new: examples, Hypothesis properties, notebooks with fakes, workflows and views) |
| `scripts/code_quality.sh all` | PASS (Ruff, Black, Flake8, Bandit) |
| `lakehouse-validate-workflows .` | CI (`audit_cd`, PR #6) |

## uat (2026-11-30)
| Check | Result |
|---|---|
| `audit-uat-polaris_deploy` | success: three bronze tables created (their `CREATE_TABLE` events are in silver) |
| `audit-uat-polaris_audit` (manual 09:00Z) | success: bronze and silver tasks, `verify_workloads_succeeded` |
| Bronze vs silver | events 14,316 = 14,316, scans 198 = 198, commits 67 = 67; ids distinct in every table |
| Silver content | categories `read`, `config`, `write`, `ddl`; actors `product_writer` (writer), `platform_service` (StarRocks, reconciler); data product and environment set for product namespaces (realm-level events have none); Spark scans `engine spark`, StarRocks scans `engine starrocks` with masked filters (`ref(name="event_date") == ?`); commits by `srv-audit-writer` (`append`) |
| Gold | the four views were skipped by the run's view deploy (silver didn't exist yet, platform rule), deployed by `audit-uat-deploy_materialized_views`; all `IS_ACTIVE`, first refresh `SUCCESS`; contents checked (catalog changes show the deploy's `CREATE_TABLE` calls as completed) |

## Findings
- Some Polaris operations record only their `AFTER_` event (`LOAD_TABLE`), so `mv_polaris_principal_day.incomplete` covers only operations that record both phases: documented (README limits, PR-30).
- The first `polaris_audit` run after the merge deploys no view (silver doesn't exist yet); the next run, or `<bundle>-deploy_materialized_views`, does. Same in production: run `audit-main-polaris_deploy`, then `polaris_audit`, then let the next run (or the view deploy DAG) create the views.

## Verdict
Verification complete in uat.
