# Intent Summary: Polaris Catalog Audit

## Intent
Polaris Catalog Audit (`20261126-polaris-catalog-audit`)

## Objective
Second source of the audit data product: Polaris catalog events and the Iceberg scan and commit reports, landed hourly as bronze, silver and masked gold views.

## Date
2026-11-30

## Scope
This repository's polaris subproject (bronze, silver, gold, workflows, tests, docs). Platform capture and exposure in opensource-lakehouse-infra intent 20261126-polaris-audit-capture (PR #2). Excluded: the cross-engine table-access view (later intent).

## Units / workstreams
polaris (one unit), paired platform intent 20261126-polaris-audit-capture

## Major requirements
- Capture Polaris catalog events plus Iceberg scan and commit reports (Q1:A), read through a StarRocks JDBC catalog over a read-only login (Q2:A); platform purges after 30 days (Q3:B).
- polaris subproject without the cross-engine view (Q4:B); scan filters masked like SQL text (Q5:A).
- Security Baseline on (enforced on new paths; platform-wide gaps recorded as exceptions); PBT Partial.

## Architecture and design decisions
- AD-1: platform-owned views audit_export.polaris_events, polaris_scan_reports, polaris_commit_reports (realm filtered, names resolved, jsonb as text).
- Bronze = id, event_time (UTC), canonical JSON payload, copied_at, copy_task; three tables *_pg_brz.
- Two tasks each looping over three sources (a failing source fails the task after the others); polaris_audit at :50, views at :05; manual polaris_deploy.
- Pure logic in notebooks/common/polaris_audit.py reusing audit_sql unchanged; own Iceberg filter masker.
- Silver: one row per event phase (BEFORE/AFTER), operation categories read/write/ddl/admin/config/other, service-account- prefix stripped for actor types, StarRocks scans kept as platform_service.

## Implementation decisions
- Decimal checked explicitly when serializing view rows; silver column lists built by tuple unpacking (Black/Flake8); polaris notebooks loaded by path in tests (file names shared with starrocks).
- View comments without ';' (platform file rule).

## Deviations
- Resiliency Baseline enabled at requirements, then turned off by the user (PoC); NFR stages skipped.
- Requirements P-2 corrected: StarRocks also sends scan reports (as service-account-srv-starrocks).
- Iceberg sends scan filters already sanitized ((hash-...)/(date-...) placeholders); masking kept as a second safeguard.
- Some Polaris operations record only their AFTER event (LOAD_TABLE): mv_polaris_principal_day.incomplete covers only operations with both phases (documented).
- The first run after a merge deploys no view (silver absent); deploy_materialized_views run once in uat and prod.

## Verification
construction/build-and-test/build-and-test-summary.md: pytest 347 passed, code_quality all PASS; uat 2026-11-30 (14,316 events, 198 scans, 67 commits, ids distinct; four views active) and production (15,266 events, 403 scans, 85 commits; four views active).

## Canonical documents updated
- aidlc-docs/knowledge/opensource-lakehouse/application-design.md
- aidlc-docs/knowledge/polaris/application-design.md
- aidlc-docs/knowledge/polaris/functional-design/catalog-audit.md

## Superseded decisions
- Resiliency decisions (backup and restore, single host, deferred tests) superseded by turning the baseline off; see archived requirements.
- NFR Requirements and NFR Design EXECUTE superseded by SKIP (execution plan).

## Archived artifacts
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/build-and-test/build-and-test-summary.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/plans/polaris-code-generation-plan.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/plans/polaris-functional-design-plan.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/polaris/code/summary.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/polaris/functional-design/business-logic-model.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/polaris/functional-design/business-rules.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/construction/polaris/functional-design/domain-entities.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/application-design/application-design.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-dependency.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/application-design/component-methods.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/application-design/components.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/application-design/services.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/plans/application-design-plan.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/plans/execution-plan.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirement-clarification-questions.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirement-verification-questions.md
- aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/aidlc-docs/current/inception/requirements/requirements.md

## Archive
- Full artifacts and audit snapshot: `aidlc-docs/archive/20261126-polaris-catalog-audit/full-artifacts/`
