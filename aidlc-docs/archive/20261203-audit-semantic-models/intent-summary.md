# Intent Summary: Audit Semantic Models

## Intent
Audit Semantic Models (`20261203-audit-semantic-models`)

## Objective
One Apache Ossie semantic model per audit source (StarRocks, Polaris, Airflow, lineage) over the silver and lineage gold tables, for a BI tool and an AI text-to-SQL agent.

## Date
2026-12-03

## Scope
semantic_models/ (four Ossie 0.3.0.dev0 models, pinned schema), tests/semantic_models, README; plus the duplicate repair the production checks needed (starrocks_remove_duplicates). Related: opensource-lakehouse-sample-dp 20261130-tpch-semantic-model; infra 20261130-metabase-semantic-model (deployer, paused).

## Units / workstreams
semantic models, starrocks duplicate repair

## Major requirements
- R-1 to R-4: models audit_starrocks, audit_polaris, audit_airflow, audit_lineage with fields, keys, relationships, metrics and examples.
- TR-4: tests tie each model to the table definitions in notebooks/common.
- TR-8: remove the duplicate StarRocks silver rows found by the checks.

## Architecture and design decisions
- D1 silver and lineage gold tables, for owners, developers and an agent; analysts later.
- D2 raw text columns left out, masked forms kept, copy columns hidden.
- D3 no bronze.
- D4 semantic_models/<project>/<project>.yml, models audit_<project>, production sources.
- D5 joins across sources as ai_context text only.
- TR-7 data checks run by hand, not in build or deploy; no Jenkins StarRocks credential.

## Implementation decisions
- Models generated once from the column definitions in notebooks/common plus a hand-written spec per source (generator not kept; the YAML is the source).
- Metrics follow the production views' counting (Polaris calls on phase after; Airflow tries with attempted).
- Duplicate repair: one query per table, Iceberg dynamic partition overwrite of only the partitions with duplicates, no driver-side actions.

## Deviations
- The duplicate repair was added to this intent (found by its checks) instead of a separate intent.

## Verification
construction/build-and-test/build-and-test-summary.md: Ossie validator for four models; 540 tests, 15 Spark tests, code quality; production checks by the user (72 metrics and 21 examples run and return rows; keys and relationships hold); StarRocks duplicates removed in prod, 0 duplicate keys on re-check.

## Canonical documents updated
- aidlc-docs/knowledge/opensource-lakehouse/application-design.md
- aidlc-docs/knowledge/starrocks/application-design.md
- aidlc-docs/knowledge/polaris/application-design.md
- aidlc-docs/knowledge/airflow/application-design.md
- aidlc-docs/knowledge/lineage/application-design.md

## Superseded decisions
- None recorded

## Archived artifacts
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/aidlc-docs/current/inception/plans/execution-plan.md
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/semantic_models/starrocks/starrocks.yml
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/semantic_models/polaris/polaris.yml
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/semantic_models/airflow/airflow.yml
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/semantic_models/lineage/lineage.yml
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/workflows/starrocks/starrocks_remove_duplicates.json
- aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/README.md

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261203-audit-semantic-models/full-artifacts/`
