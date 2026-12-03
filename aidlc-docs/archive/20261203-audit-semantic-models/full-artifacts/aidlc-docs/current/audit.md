# Audit Archive Pointer

The complete audit history through intent `20261203-observability-product-docs` is preserved at `aidlc-docs/archive/20261203-observability-product-docs/full-artifacts/aidlc-docs/current/audit.md`.

## Intent Closure: 20261203-observability-product-docs
**Archive**: `aidlc-docs/archive/20261203-observability-product-docs`
**Summary**: `aidlc-docs/archive/20261203-observability-product-docs/intent-summary.md`

## Intent Start: 20261203-audit-semantic-models
**Timestamp**: 2026-12-03T11:00:00Z
**User Input**: "no lets create the semantic models for the audit data products . for now popose one model per source"
**AI Response**: "Opened on branch audit-semantic-models. Workspace detection: four subprojects, 11 silver tables, 2 lineage gold tables, 16 views. Proposal written as requirements: one Ossie 0.3.0.dev0 model per source (audit_starrocks, audit_polaris, audit_airflow, audit_lineage) over silver and gold tables; raw text columns left out; cross-source joins described in text; decisions D1-D6 taken with the recommended options under the standing instruction."
**Context**: INCEPTION - Requirements Analysis; awaiting approval.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Requirements approval and construction
**Timestamp**: 2026-12-03T11:30:00Z
**User Input**: "approve and continue"
**AI Response**: "Requirements approved with D1-D6 as proposed; production checks prepared as SQL for the user (StarRocks access from the session was not granted). Workflow plan: Code Generation and Build and Test. Generated four Ossie 0.3.0.dev0 models from the table definitions in notebooks/common (audit_starrocks 2 datasets, 15+3 metrics, 5 examples; audit_polaris 3 datasets, 18 metrics, 5 examples; audit_airflow 3 datasets, 18 metrics, 2 relationships, 6 examples; audit_lineage 5 datasets, 18 metrics, 4 relationships, 5 examples), the pinned Ossie schema, tests/semantic_models (29 tests), README section. Ossie validator passed for all four; 531 tests and code quality passed."
**Context**: CONSTRUCTION - Build and Test; production checks pending.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Production checks and where checks belong
**Timestamp**: 2026-12-03T12:30:00Z
**User Input**: "should this checks not be part of the build process ? also for tcph data product?" / "i can create a credential in jenkins for starroks for a jenkins-reader user" / "what is the deploy time feedback?" / "we did not plan to convert the model into materalized views.." / "in the future i will want the same model file to be use to build bi tool model and also agent , so lets leave the build out for now"
**AI Response**: "Production checks run by the user (read-only): all metrics and 20 of 21 examples run; Polaris, Airflow and lineage keys unique; 6 of 7 relationships fully resolve. Findings: starrocks_audit_event 987 duplicate event_key (same rows loaded twice 4 s apart on 2026-12-02 11:19, a data defect), starrocks_audit_table_access 105 true duplicates, 42 Airflow log entries of runs Airflow deleted (expected). The lineage downstream example now uses tpch_orders_db_brz (returns rows). Advised against a Jenkins StarRocks credential; proposed deploy-time checks. User decision: no data checks in build or deploy for now (TR-7); clarified that a model deploy doesn't create materialized views."
**Context**: CONSTRUCTION - Build and Test; duplicate diagnostics pending.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Build and Test: duplicate diagnostics
**Timestamp**: 2026-12-03T13:00:00Z
**User Input**: "done"
**AI Response**: "Diagnostics (read-only, run by the user): all 1974 duplicated starrocks_audit_event rows (987 keys) were loaded at 2026-12-02 11:19 and are identical except loaded_at; the 105 duplicated table-access keys are the same incident. Cause: two audit-main-starrocks_audit runs (catch-up of 2026-12-01 20:20 and 2026-12-02 10:20) ran the silver task concurrently (11:18:33 and 11:18:34) through one checkpoint; the platform DAG factory doesn't set max_active_runs (Airflow default 16). Models unchanged (event_key is the identity); airflow_audit_log notes that log entries of deleted runs have no run. Follow-ups outside this intent: platform max_active_runs = 1 for product DAGs; one-off removal of the duplicated StarRocks silver rows in prod."
**Context**: Build and Test complete; Deploy handoff (PR into uat).
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Duplicate cleanup (TR-8)
**Timestamp**: 2026-12-03T13:30:00Z
**User Input**: "merged, create the uat>main pr" / "lets quickly do 2"
**AI Response**: "Promotion PR #27 opened. Production is written only through Airflow as srv-audit-writer, so the cleanup is a manual, confirmed ops workflow starrocks_remove_duplicates: one deduplicating query per silver table, written with Iceberg dynamic partition overwrite (only partitions with a duplicate key; events keep the earliest loaded_at); no collects or counts. Tests: unit tests and a real Iceberg test in the Spark image (later copy removed, clean partition's files untouched, second run changes nothing). 540 tests, 15 Spark tests and code quality pass. PR into uat; the user runs it in uat and prod."
**Context**: CONSTRUCTION complete for TR-8; Deploy handoff.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---

## Verification and closure
**Timestamp**: 2026-12-03T14:00:00Z
**User Input**: "merged, create the uat>main pr" / "done"
**AI Response**: "Promotion PR #29 opened and merged by the user; the user ran starrocks_remove_duplicates in prod and the verification checks: 0 duplicate keys in starrocks_audit_event (16031 rows) and starrocks_audit_table_access (3586 rows). Verification passed (construction/build-and-test/build-and-test-summary.md); intent closed with compaction."
**Context**: DEPLOY - closure.
**User**: cdiogo1979
**Email**: cdiogo@gmail.com

---
