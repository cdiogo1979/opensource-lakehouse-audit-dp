# AI-DLC State Tracking

## Project Information
- Project Type: Brownfield
- Start Date: 2026-11-26T09:30:20Z
- Current Stage: DEPLOY - Deploy (uat → main PR)
- Intent: Second source of the audit data product: Polaris catalog activity (catalog events, and the Iceberg scan and commit reports that Spark sends), so table reads and writes through Spark in Jupyter and Airflow become auditable next to the StarRocks source.
- Intent ID: 20261126-polaris-catalog-audit
- Previous Intent: aidlc-docs/archive/20261125-starrocks-query-audit (closed)

## Workspace State
- **Existing Code**: Yes. Root: /Users/carlosdiogo/code_repo/opensource-lakehouse-audit-dp. Branch `polaris-catalog-audit` from `main` (`539f20a`).
- **Reverse Engineering Needed**: No. Canonical knowledge `aidlc-docs/knowledge/` covers the repository and the `starrocks` subproject.
- **Related repository**: `/Users/carlosdiogo/code_repo/opensource-lakehouse-infra` (the platform); platform work for this intent is a paired intent there.

### Paired intent live checks (2026-11-26, `opensource-lakehouse-infra` 20261126-polaris-audit-capture, deployed)
- Source: StarRocks `polaris_audit.audit_export.{polaris_events, polaris_scan_reports, polaris_commit_reports}` (AD-1 as designed; `catalog_name`, `namespace_name`, `table_name` resolved; `additional_properties`, `metadata` as JSON text). Grants: `USAGE` on the catalog plus `SELECT` on `audit_export` for `role_audit_{owner,developer,writer}`; analysts denied.
- Events: `BEFORE_`/`AFTER_` pairs sharing `request_id`; types seen `GET_CONFIG` (resource `REALM`, empty `catalog_id`), `LOAD_TABLE`, `REFRESH_TABLE`, `UPDATE_TABLE` (a commit), list and principal calls by `root` (reconciler); `CHECK_EXISTS_TABLE` and `config_response` not recorded (platform filter). `resource_identifier` is `<namespace>.<table>`; `events.catalog_id` holds the catalog name. `AFTER_LOAD_TABLE` properties: `namespace`, `table_name`, `table_uuid`, `table_location`, `table_schema`, `table_current_snapshot_id`, `table_format_version`, `table_last_updated_ms`.
- Principals: Keycloak usernames for people, `srv-<product>-writer`, `service-account-srv-starrocks` (StarRocks' catalogs), `root` (reconciler).
- Scan reports: from Spark (`metadata.engine-name` `spark`) and from StarRocks (`service-account-srv-starrocks`); `filter_expression` `true` for a full scan; `projected_field_names` comma-separated.
- Commit reports: pending the first run with reporting on (see the paired intent's Build and Test).
- Volume: about 1,500 events an hour; purge keeps 30 days.

### Probe P-1 (Polaris 1.8.0 capabilities, 2026-11-26, from the running image and database)
1. **Event listener**: `polaris.event-listener.type` supports `persistence-in-memory-buffer` (`InMemoryBufferEventListener` over `PolarisPersistenceEventListener`, settings `buffer-time`, `max-buffer-size` under `polaris.event-listener.persistence-in-memory-buffer`), plus OpenTelemetry, AWS CloudWatch and a Kafka extension. Persisted events go to the Polaris database table `events` (`event_id`, `request_id`, `event_type`, `timestamp_ms`, `principal_name`, `resource_type`, `resource_identifier`, `additional_properties` JSONB). Which event types the persistence listener records is to be confirmed live (its code references table create, register, rename and load, namespaces and views).
2. **Iceberg metrics reports**: `polaris.iceberg-metrics.reporting.type` with `PersistingMetricsReporter` (extension `metrics-reports-jdbc`) stores the ScanReport and CommitReport that Iceberg REST clients (Spark) send, in `scan_metrics_report` (principal, request id, table, snapshot, filter, projected fields, result files and bytes, manifests) and `commit_metrics_report` (principal, snapshot, operation, added and removed files and records). The default is logging only.
3. **Schema**: the platform's Polaris database already runs schema version 6, which has `events`, `scan_metrics_report` and `commit_metrics_report`; all three are unused today (both features are off by default).
4. **Reachability**: `polaris-db` is on the `core` network only; the StarRocks FE is on `core`, Spark run containers and Jupyter servers are not.

## Code Location Rules
- **Application Code**: Workspace root (NEVER in aidlc-docs/)
- **Documentation**: aidlc-docs/ only
- **Structure patterns**: AGENTS.md

## Stage Progress
### INCEPTION PHASE
- [x] Workspace Detection — brownfield; previous intent closed; new intent opened.
- [x] Reverse Engineering — SKIPPED: canonical knowledge current.
- [x] Requirements Analysis — approved 2026-11-26; amended with the resiliency and security decisions (`requirement-clarification-questions.md`).
- [x] User Stories — SKIP (personas are the existing audit groups).
- [x] Workflow Planning — approved 2026-11-26.
- [x] Application Design — approved 2026-11-26.
- [x] Units Generation — SKIP (one unit, `polaris`)

### CONSTRUCTION PHASE
- [x] Functional Design — 2026-11-26 (recommended answers, standing approval); `construction/polaris/functional-design/`
- [x] NFR Requirements — SKIP (Resiliency off; PoC)
- [x] NFR Design — SKIP
- [ ] Infrastructure Design — SKIP (paired platform intent)
- [x] Code Generation — 2026-11-30 (`construction/polaris/code/summary.md`)
- [x] Build and Test — 2026-11-30 uat (`construction/build-and-test/build-and-test-summary.md`)

### DEPLOY PHASE
- [ ] Deploy handoff

## Extension Configuration
| Extension | Enabled | Decided At |
|---|---|---|
| Security Baseline | Yes | Requirements Analysis |
| Resiliency Baseline | No (turned off 2026-11-26, PoC) | Platform intent NFR stage |
| Property-Based Testing | Partial | Requirements Analysis |
| Workflow Conventions | Yes (always enforced) | Workflow start |

## Intent Lifecycle
<!-- intent-lifecycle:start -->
```json
{
  "archive": "aidlc-docs/archive/20261126-polaris-catalog-audit",
  "current_stage": "DEPLOY - Deploy",
  "intent_id": "20261126-polaris-catalog-audit",
  "name": "Polaris Catalog Audit",
  "previous_intent": "aidlc-docs/archive/20261125-starrocks-query-audit",
  "status": "CLOSED",
  "summary": "aidlc-docs/archive/20261126-polaris-catalog-audit/intent-summary.md"
}
```
<!-- intent-lifecycle:end -->
