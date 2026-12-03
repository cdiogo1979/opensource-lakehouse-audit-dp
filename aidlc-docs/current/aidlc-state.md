# AI-DLC State Tracking

## Project Information
- Project Type: Brownfield
- Start Date: 2026-12-03T11:00:00Z
- Current Stage: DEPLOY - handoff (PR into uat)
- Intent: Semantic models for the audit data product, one Apache Ossie model per source (StarRocks, Polaris, Airflow, lineage), over the silver and lineage gold tables.
- Intent ID: 20261203-audit-semantic-models
- Previous Intent: aidlc-docs/archive/20261203-observability-product-docs (closed)
- Related intents: opensource-lakehouse-sample-dp `20261130-tpch-semantic-model` (the first Ossie model); opensource-lakehouse-infra `20261130-metabase-semantic-model` (deployer, paused)
- Depth: Standard (four model files, tests, documentation)

## Workspace State
- Branch `audit-semantic-models` from main (ef8adbf).
- Four subprojects with silver tables (starrocks 2, polaris 3, airflow 3, lineage 3) and lineage gold tables (2); the columns are in `aidlc-docs/knowledge/<project>/functional-design/` and the silver code.

## Stage Progress
### INCEPTION PHASE
- [x] Workspace Detection
- [x] Requirements Analysis — `inception/requirements/requirements.md`, approved 2026-12-03 (D1-D6 as proposed)
- [x] Workflow Planning — `inception/plans/execution-plan.md` (Code Generation, Build and Test)
- [x] User Stories, Application Design, Units — SKIP
### CONSTRUCTION PHASE
- [x] Functional Design, NFR, Infrastructure — SKIP
- [x] Code Generation — `semantic_models/{starrocks,polaris,airflow,lineage}/*.yml`, `semantic_models/ossie-schema.json`, `tests/semantic_models/`, README
- [x] Build and Test — 2026-12-03: Ossie validator (four models), 531 tests, code quality; production checks run by the user (read-only): every metric and example runs and returns rows, keys and relationships hold except data findings outside the models (StarRocks silver duplicates from two concurrent runs on 2026-12-02 11:18; Airflow log entries of deleted runs, noted in the model)
- [x] Code Generation (TR-8) — `starrocks_remove_duplicates` workflow, `ops/ops_remove_duplicates.py`, `notebooks/common/dedup_tables.py`, tests (unit and Iceberg on Spark), README
- [x] Build and Test (TR-8) — 540 tests, 15 Spark tests, code quality
### DEPLOY PHASE
- [x] Deploy handoff — PR #26 (uat), #27 (main)
- [ ] Deploy handoff (TR-8) — PR into uat; then the user runs `starrocks_remove_duplicates` in uat and prod and re-runs the duplicate checks

## Extension Configuration
| Extension | Enabled | Decided At |
|---|---|---|
| Security Baseline | Yes | Requirements Analysis |
| Resiliency Baseline | No (PoC) | Requirements Analysis |
| Property-Based Testing | No (data files) | Requirements Analysis |

## Intent Lifecycle
<!-- intent-lifecycle:start -->
```json
{
  "current_stage": "DEPLOY - handoff (PR into uat)",
  "intent_id": "20261203-audit-semantic-models",
  "name": "Audit Semantic Models",
  "previous_intent": "aidlc-docs/archive/20261203-observability-product-docs",
  "status": "ACTIVE"
}
```
<!-- intent-lifecycle:end -->
