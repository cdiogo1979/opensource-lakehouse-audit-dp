# Requirements — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Depth: **Standard**. Answers: [requirement-verification-questions.md](requirement-verification-questions.md). Probe P-1: `aidlc-state.md`.

## Intent analysis
| Item | Value |
|---|---|
| User request | "which would be the next audit source to integrate?" / "go ahead" (Polaris catalog events, recommended) |
| Context | Second source of the `audit` data product. Spark reads and writes (Jupyter and Airflow) go through Polaris and are invisible to the StarRocks source |
| Request type | New Feature (new subproject `polaris`) |
| Scope | Multiple components in this repository; depends on a paired platform intent in `opensource-lakehouse-infra` |
| Complexity | Moderate |

## Context and constraints
- Polaris 1.8.0 can persist catalog events (`events`) and the Iceberg scan and commit reports sent by REST clients (`scan_metrics_report`, `commit_metrics_report`) in its own Postgres database. The tables exist (schema version 6) but both features are off.
- `polaris-db` is reachable from the StarRocks FE only, not from Spark run containers or Jupyter servers. Product code reaches it through StarRocks (Q2:A).
- One Polaris instance serves every environment: prod, uat and dev all pull the same real stream into their own bronze tables (as the StarRocks source).
- Access is granted per namespace and per MV database (platform model).

## Functional requirements

### FR-1 Capture (platform, paired intent)
- FR-1.1 Polaris persists catalog events: `polaris.event-listener.type=persistence-in-memory-buffer`, with buffer time and size set by the platform (Q1:A).
- FR-1.2 Polaris persists the Iceberg scan and commit reports: `polaris.iceberg-metrics.reporting.type` set to the persisting reporter (extension `metrics-reports-jdbc`) (Q1:A).
- FR-1.3 Spark (Jupyter and Airflow runs, through `lakehouse_spark`) sends scan and commit reports to Polaris; if the Iceberg REST client's reporting is off by default or filtered, the platform enables it.
- FR-1.4 Retention in Polaris's database: a platform schedule deletes rows older than **30 days** from the three tables (Q3:B). That is the bronze catch-up window.

### FR-2 Exposure (platform, paired intent) (Q2:A)
- FR-2.1 A read-only Postgres login with `SELECT` on the three tables only (no other Polaris tables, no write).
- FR-2.2 A StarRocks JDBC catalog over that login (name settled at Application Design, for example `polaris_audit`). The Postgres JDBC driver is vendored with a SHA-256 lock, as the AuditLoader plugin.
- FR-2.3 `platform_sources` gets a `polaris_audit` source: `srv-audit-writer` and the audit owner and developer roles may read the catalog; analysts may not.
- FR-2.4 The bronze task reads it with the existing `lakehouse_starrocks.connect()` (Airflow: writer token; Jupyter: the user's LDAP password).

### FR-3 Bronze (this repository)
- FR-3.1 A new subproject `polaris` (folders under `workflows/`, `notebooks/workload/`, `materialized_views/`, `aidlc-docs/knowledge/`).
- FR-3.2 One bronze table per source table (catalog events, scan reports, commit reports), naming `<project>_<entity>_<source>_brz`. Each holds the source row unchanged as canonical JSON, plus its id, event time (UTC, from `timestamp_ms`) and load metadata. Created by a `deploy/` notebook.
- FR-3.3 The pull starts at the bronze watermark minus a lookback (default 30 minutes), so a re-run, late rows (the listener's buffer) or missed runs (up to the 30 days of FR-1.4) lose no rows. Bronze may hold re-read rows twice; silver drops them by id.
- FR-3.4 Only rows of the platform's realm are pulled.

### FR-4 Silver (this repository)
- FR-4.1 An hourly workflow `polaris_audit` merges new bronze rows into silver tables for catalog events, scans and commits, deduplicated by the source id (`event_id`, `report_id`), insert-only.
- FR-4.2 Silver normalizes: event time (UTC), principal, request id, catalog, namespace, table or view, event or report type, and for scans: snapshot, schema, projected columns, result data files, file bytes, manifests scanned and skipped; for commits: snapshot, sequence number, operation, data and delete files and records added and removed.
- FR-4.3 Silver derives, reusing the StarRocks source's rules where they apply:
  - **actor type**: person, product writer (`srv-<product>-writer`), platform service;
  - **data product** and **environment**: from the catalog and namespace (`<token>_lh`, `<token>_lhuat`, `<token>_lhdev`);
  - **masked filter**: the scan filter with every literal replaced by `?` (Q5:A).
- FR-4.4 The full scan filter stays in silver alongside the masked one (Q5:A).

### FR-5 Gold (this repository) (Q4:B)
- FR-5.1 StarRocks materialized views in the product's MV database (`materialized_views/polaris/`), refreshed hourly, reading silver only:
  - table reads through Spark per principal per table per day (scans, files, bytes);
  - table writes per table per day (commits by operation, files and records added and removed);
  - catalog changes (create, rename, drop, register of tables, views and namespaces), detail;
  - catalog activity per principal and data product per day.
- FR-5.2 No gold view exposes the full filter; detail views show projected columns and the masked filter only.
- FR-5.3 A cross-engine table-access view (StarRocks and Spark together) is out of scope: a later intent (Q4:B).

### FR-6 Access
- FR-6.1 The existing `audit` product groups apply unchanged: owners and developers read the namespace (full filter); analysts read the MV database only.
- FR-6.2 `data-products/audit.yaml` gains the `polaris_audit` source (FR-2.3), with its justification documented in the file.

### FR-7 Retention
- FR-7.1 Iceberg tables in the data product keep every row (as the StarRocks source). Snapshot expiry and compaction may be added; they don't remove rows.

## Non-functional requirements
- NFR-1 Freshness: production silver and gold within about 1 hour plus one run, plus the listener's buffer time.
- NFR-2 Correctness: no lost rows across re-runs, retries and catch-up within 30 days; no duplicates in silver and gold.
- NFR-3 Resource use: the hourly run fits the single Spark container per DAG run; tasks ordered with `runs_after`.
- NFR-4 Privacy: full filter only where FR-6.1 allows; the masked filter must not leak literals (property-tested).
- NFR-5 Rules of this repository (AGENTS.md): workflow JSON only, notebook structure and naming, configs without secrets, Black/Ruff/Flake8/Bandit clean, README and AGENTS.md current.
- NFR-6 Testing: example-based tests for every notebook, workflow and MV; property-based tests for pure functions (filter masking, row mapping, event time conversion, actor and product inference) (PBT Partial).
- NFR-7 Security (Security Baseline): least privilege end to end (read-only login on three tables, the catalog granted to writer, owner and developer only); no credentials in this repository, the JDBC catalog's password held by the platform and not readable by product roles; inputs from the source (names, JSON) treated as data, never as SQL; the chosen controls recorded per SECURITY rule at design.
- NFR-8 Robustness (Resiliency Baseline off since 2026-11-26; kept as plain requirements): idempotent loads (FR-3.3, FR-4.1); a run that can't reach the source fails visibly in Airflow; the catch-up limit (30 days) and the listener's in-memory buffer (events not yet flushed are lost if Polaris stops abruptly) are documented, with the buffer kept short.

## Resiliency and security decisions (amendment 2026-11-26, [requirement-clarification-questions.md](requirement-clarification-questions.md))

> 2026-11-26: the Resiliency Baseline is turned off by the user ("skip all resiliency requirements, it was a mistake, this is for poc only"). The resiliency rows below are kept for the record only and no longer bind the design; the Security scope row stays in force.
The Resiliency Baseline's user decisions were asked after the first approval of this document; these answers amend it and propagate to the design stages.
| Decision | Answer |
|---|---|
| RTO/RPO, DR strategy (RESILIENCY-02, -11) | **Hours, Backup & Restore**. Recovery: redeploy from git; re-pull bronze from Polaris's database within its 30 days (FR-1.4); rebuild silver from bronze; gold views refresh from silver. RPO is bounded by the 30-day window and the listener's in-memory buffer (NFR-8) |
| Change management (RESILIENCY-03) | Existing process: feature branch → PR to `uat` → validate in uat → PR to `main` |
| CI/CD (RESILIENCY-04) | Existing: Jenkins (`audit/audit_ci`) and the Airflow git bundles (`audit-uat`, `audit-main`) |
| Rollback (RESILIENCY-04) | Revert or redeploy the previous commit. Tables are add-only (new tables, insert-only merges), so no schema reversal |
| Deployment style (RESILIENCY-04) | Direct / in-place |
| Topology (RESILIENCY-08) | Single host (one Docker host, no zones or regions), accepted for this local platform |
| Incident response (RESILIENCY-15) | No formal process: AI-DLC proposes a lightweight runbook and a correction-of-errors note (Deploy handoff) |
| Resiliency testing (RESILIENCY-14) | Deferred to a separately scheduled activity: scenarios captured at design (missed runs and catch-up, re-run idempotency, Polaris restart and buffer loss, silver rebuild from bronze); not executed in this intent |
| Security scope (SECURITY-01, -14) | Enforced on what this intent adds: the new StarRocks → `polaris-db` connection uses **TLS** (the paired intent enables TLS on `polaris-db`), credentials stay in the platform. Existing platform-wide gaps (encryption at rest of RustFS and Postgres, alerting on authentication failures) are recorded as platform exceptions with an owner, not fixed here |

- FR-2.5 (from the security decision) The JDBC catalog connects to `polaris-db` over TLS, verifying the server certificate; the platform owns the certificate.

## Extensions
| Extension | Decision |
|---|---|
| Security Baseline | Yes (blocking) |
| Resiliency Baseline | No (turned off 2026-11-26, PoC) |
| Property-Based Testing | Partial |

## Dependencies and open points
- **D-1 Paired platform intent** in `opensource-lakehouse-infra`: FR-1 (listener, metrics persistence, Spark reporting, 30-day purge), FR-2 (read-only login, JDBC catalog, driver lock, `platform_sources.polaris_audit`), FR-6.2.
- **P-1 To verify live in the paired intent**:
  - which event types the persistence listener records (table loads? namespace and view changes? grants?);
  - that Spark's Iceberg REST client sends scan and commit reports to Polaris, and what `principal_name` holds for a Jupyter user and for `srv-<product>-writer` (Keycloak username or subject id);
  - that StarRocks 4.1.7's JDBC catalog reads Postgres `jsonb` and `bigint` columns (or the login sees views that cast them);
  - the realm id, and whether `catalog_id` maps to the catalog name or needs a lookup (a lookup must stay within FR-2.1, for example a view);
  - whether StarRocks' own Iceberg reads also produce catalog events (they go through Polaris, so they'd appear as Spark-like activity by `srv-starrocks`).
- **P-2** ~~StarRocks reads Iceberg directly with vended credentials and sends no scan reports~~ **Corrected 2026-11-26 (paired intent's live checks)**: StarRocks' Iceberg catalogs also send scan reports and catalog events, as `service-account-srv-starrocks` (the platform's catalog identity, not the person who ran the query). Silver keeps them with actor type `platform_service`; who ran the query stays in the StarRocks source. Combining them is the deferred cross-engine view (FR-5.3).
