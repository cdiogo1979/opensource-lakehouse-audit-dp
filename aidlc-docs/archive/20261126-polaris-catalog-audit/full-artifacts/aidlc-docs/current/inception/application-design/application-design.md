# Application Design — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Consolidates [components.md](components.md), [component-methods.md](component-methods.md), [services.md](services.md), [component-dependency.md](component-dependency.md). Decisions: [application-design-plan.md](../plans/application-design-plan.md) Q1–Q7 (all A).

## Summary
A new subproject `polaris` that mirrors the `starrocks` one: the platform exposes Polaris's audit rows as three views through a StarRocks JDBC catalog; an hourly `polaris_audit` workflow (minute 50) pulls them into three bronze tables and merges them into three silver tables; four hourly StarRocks views give analysts masked aggregates.

```text
Polaris --(P1)--> polaris-db (30 days) --views (P2), TLS login (P3, P4)--> JDBC catalog polaris_audit (P5, P6)
  --C3 bronze (:50)--> *_pg_brz (3) --C4 silver--> polaris_catalog_event / _scan_report / _commit_report --C5 (:05)--> mv_polaris_* (4)
```

## Decisions
| Id | Decision | Source |
|---|---|---|
| AD-1 | Platform-owned views `audit_export.polaris_events`, `polaris_scan_reports`, `polaris_commit_reports`: realm filtered, names resolved, `jsonb` as text; the login sees only them | Q1:A |
| AD-2 | Bronze: id, `event_time` (UTC), canonical JSON `payload`, `copied_at`, `copy_task`; tables `polaris_catalog_event_pg_brz`, `polaris_scan_report_pg_brz`, `polaris_commit_report_pg_brz` | Q2:A |
| AD-3 | Two tasks, each looping over the three sources; one source's failure doesn't stop the others but fails the task | Q3:A |
| AD-4 | `polaris_audit` at `50 * * * *`, views at :05; manual `polaris_deploy` | Q4:A |
| AD-5 | Pure logic in `notebooks/common/polaris_audit.py`, reusing `audit_sql` unchanged | Q5:A |
| AD-6 | Silver: `availableNow` stream per bronze table, checkpoint `<checkpoint_path>/polaris/<table>`, insert-only MERGE by source id | Q6:A |
| AD-7 | No dev sample generator | Q7:A |
| AD-8 | New config key `polaris_audit_source: "polaris_audit.audit_export"` in `configs/{dev,uat,prod}.yml` | AD-1 |
| AD-9 | Filter masking is its own masker for Iceberg expression strings (column references are quoted there, so `audit_sql.mask_sql` would hide them) | FR-4.3, NFR-4 |

## Requirements coverage
| Requirement | Where |
|---|---|
| FR-1, FR-2 (incl. FR-2.5 TLS) | Platform P1–P7 (paired intent), contract AD-1 |
| FR-3 | C2, C3, AD-2 |
| FR-4 | C1, C4, AD-6, AD-9 |
| FR-5 | C5 |
| FR-6 | P6; silver in the namespace (owners, developers), views in the MV database (analysts) |
| FR-7 | Nothing deletes bronze or silver rows |
| NFR-1 | :50 run + :05 refresh ≈ 15 min after the run, within the hour plus the listener buffer |
| NFR-2 | Watermark lookback, dedup by source id, checkpoint |
| NFR-3 | Two tasks, one container, `runs_after` |
| NFR-4 | AD-9, no view reads `payload` or `filter_expression` |
| NFR-5, NFR-6 | C6; repository rules |
| NFR-7, NFR-8 | Below |

## Security compliance (this stage)
| Rule | Status | Design |
|---|---|---|
| SECURITY-01 | Compliant (new path) / platform exception | TLS on the StarRocks → `polaris-db` connection (P4); encryption at rest of RustFS and Postgres recorded as a platform exception (requirements amendment) |
| SECURITY-02, -04, -08, -12 | N/A | No network intermediaries, HTML endpoints, application endpoints or login code here; credentials stay in the platform (JDBC catalog properties, token broker) |
| SECURITY-03 | Designed | One JSON log record per source per task (counts, watermark), never payloads, filters or credentials |
| SECURITY-05 | Designed | Only parameter is the watermark (bound with `%s`); view and table names from config checked against a plain-identifier pattern |
| SECURITY-06 | Compliant | Login `SELECT` on three views only (P3); catalog usage for writer, owners and developers only (P6); the writer writes only the audit namespace |
| SECURITY-09, -10 | Planned | No new Python dependency; the Postgres JDBC driver pinned and checksum-verified (P5) |
| SECURITY-11 | Compliant | Privacy-critical masking isolated in C1; defense in depth (views restrict columns and realm, StarRocks grants, masking in gold). Misuse cases: literals such as customer ids in scan filters (masked in gold); crafted names in payloads (treated as data, never concatenated into SQL); someone tries to read Polaris internals through the catalog (only the three views exist for the login) |
| SECURITY-13 | Designed | Payload parsed with `json.loads` only; driver checksum (P5); silver is insert-only, so audit rows aren't changed after load |
| SECURITY-14 | Partly in scope / platform exception | Logs retained in the product without expiry; the product writer can't delete source rows (read-only login); alerting on authentication failures is a platform exception (requirements amendment) |
| SECURITY-15 | Designed | Connection closed in `finally`; a failed source fails the task (fail closed, no partial success reported) |

## Resiliency compliance (this stage)
| Rule | Status | Design |
|---|---|---|
| RESILIENCY-01 | Compliant | Criticality: capture P1 **Medium** (lost events can't be recovered); exposure P2–P6 **Low** (an outage delays, the 30-day window covers it); C3, C4, C5 **Low** (rebuildable from the source or bronze). Impact of unavailability: audit questions unanswerable for the outage, no effect on other products. Dependencies: upstream Polaris, `polaris-db`, StarRocks FE, RustFS, Airflow, Spark image; downstream: audit analysts and owners |
| RESILIENCY-02, -03, -04, -08, -14, -15 | Decided | Requirements amendment (backup and restore, hours; branch → uat → main; Jenkins and commit revert; direct, single host; deferred tests; proposed runbook) |
| RESILIENCY-05, -06, -07, -09 to -13 | Assigned | NFR Requirements and NFR Design |

## PBT
Properties for C1 (mask_filter keeps references and removes literals, idempotent; ms ↔ UTC round-trip; source row → bronze → silver keeps the id; enrichment total on arbitrary payloads) identified in Functional Design (PBT-01).

## Open points carried to the paired intent (P-1)
Event types recorded by the listener; that Spark sends reports and what `principal_name` holds; nested namespaces in `namespace_name`; whether StarRocks shows the JDBC catalog password to anyone with `SHOW CREATE CATALOG` (if so, only admins may see the catalog definition).
