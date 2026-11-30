# Components — Polaris Catalog Audit

Subproject `polaris` (new). Decisions: [application-design-plan.md](../plans/application-design-plan.md) Q1–Q7 (all A). Requirements: [requirements.md](../requirements/requirements.md).

## In this repository
| Id | Component | Location | Responsibility | FR |
|---|---|---|---|---|
| C1 | Polaris audit logic | `notebooks/common/polaris_audit.py` | Pure Python, no Spark. Source names and column contracts (bronze, silver); source row → bronze tuple; payload → silver row for each source; the Iceberg filter masker; epoch-ms → UTC. Reuses `audit_sql`'s source-neutral helpers (`actor_type`, `infer_scope`, `utc_naive`, `canonical_json`, `deduplicate`, `chunked`, `ddl_columns`) without changing them (Q5:A) | FR-3.2, FR-4.2–4.4 |
| C2 | Bronze deploy | `notebooks/workload/polaris/deploy/deploy_bronze_tables.py`; workflow `workflows/polaris/polaris_deploy.json` (manual) | Creates the three bronze tables if missing, checks them otherwise; never alters | FR-3.2 |
| C3 | Bronze ingestion | `notebooks/workload/polaris/bronze/bronze_ingestion.py`; task 1 of `workflows/polaris/polaris_audit.json` | For each source in turn: watermark, pull through `lakehouse_starrocks.connect()` from the platform's views, append; the task fails at the end if any source failed (Q3:A) | FR-2.4, FR-3.3, FR-3.4 |
| C4 | Silver processing | `notebooks/workload/polaris/silver/silver_processing.py`; task 2, after C3 | For each bronze table in turn: `availableNow` stream, driver-side enrichment with C1, insert-only MERGE by source id (Q6:A) | FR-4.1–4.4 |
| C5 | Gold views | `materialized_views/polaris/mv_polaris_*.sql` (4) | Hourly StarRocks async views over silver, in the MV database; masked filter only | FR-5.1, FR-5.2 |
| C6 | Tests | `tests/polaris/` | Example tests per notebook, workflow and view; Hypothesis properties for C1 (PBT Partial) | NFR-6 |
| — | Docs | `README.md`, `AGENTS.md`, `aidlc-docs/knowledge/polaris/` | Name the subproject, its source and workflows | NFR-5 |

No dev sample generator: dev pulls the real stream; tests use fixtures (Q7:A).

## In the platform (paired intent, `opensource-lakehouse-infra`)
| Id | Component | Responsibility | FR |
|---|---|---|---|
| P1 | Polaris capture config | Event listener `persistence-in-memory-buffer` (short buffer), persisting metrics reporter, Spark reporting on | FR-1.1–1.3 |
| P2 | Export views | Schema `audit_export` in Polaris's database with three views (AD-1), owned by the platform | FR-2.1, FR-3.4 |
| P3 | Read-only login | `polaris_audit_reader`: `CONNECT`, `USAGE` on `audit_export`, `SELECT` on the three views only | FR-2.1, SECURITY-06 |
| P4 | TLS on `polaris-db` | Server certificate from the platform CA; the login may connect over TLS only | FR-2.5, SECURITY-01 |
| P5 | StarRocks JDBC catalog | `polaris_audit`, over P3 and P4, with the Postgres driver vendored and SHA-256 locked | FR-2.2, SECURITY-13 |
| P6 | Grants | `platform_sources.polaris_audit` in `data-products/audit.yaml`: catalog usage for `srv-audit-writer`, audit owners and developers; not analysts | FR-2.3, FR-6.2 |
| P7 | Purge | Platform schedule deleting source rows older than 30 days | FR-1.4 |
