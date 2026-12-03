# Intent Summary: Observability Product Docs

## Intent
Observability Product Docs (`20261203-observability-product-docs`)

## Objective
Document the audit (observability) data product as a whole: what it answers, its sources and tables in one view, how to query and join them, and how to operate it.

## Date
2026-12-03

## Scope
README (three new sections, stale copy_task wording) and repository knowledge. Paired: opensource-lakehouse-infra 20261203-observability-docs. Documentation only.

## Units / workstreams
audit product docs

## Major requirements
- FR-1 product overview with diagram and table catalog.
- FR-2 using the data: where to query, checked examples, joins across sources.
- FR-3 operating the product.
- FR-4 consistency and links to the platform's observability reference.

## Architecture and design decisions
- Examples published with production names after running against uat, which holds the same tables and production's records.

## Implementation decisions
- Spark application ID join through get_json_string(metadata, '$.app-id') on Polaris reports.

## Deviations
- None recorded

## Verification
construction/build-and-test/build-and-test-summary.md: ten example queries run against the uat audit tables; schedules, refresh minutes and table catalog checked against the code; anchors resolve; 502 tests pass.

## Canonical documents updated
- aidlc-docs/knowledge/opensource-lakehouse/application-design.md

## Superseded decisions
- copy_task described as 'bronze_ingestion' replaced by the Airflow task name.

## Archived artifacts
- aidlc-docs/archive/20261203-observability-product-docs/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md
- aidlc-docs/archive/20261203-observability-product-docs/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261203-observability-product-docs/full-artifacts/README.md

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261203-observability-product-docs/full-artifacts/`
