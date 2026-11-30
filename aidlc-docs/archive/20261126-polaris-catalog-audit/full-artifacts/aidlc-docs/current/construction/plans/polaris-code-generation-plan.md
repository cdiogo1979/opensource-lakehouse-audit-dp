# Code Generation Plan — `polaris` (catalog-audit)

Intent `20261126-polaris-catalog-audit`. Single source of truth for Code Generation. Design: Application Design C1–C6 (AD-1 to AD-9), [functional design](../polaris/functional-design/) (PR-1 to PR-41). Branch `polaris-catalog-audit`. Approved under the user's standing instruction ("consider recommended actions approved and proceed").

- [x] **1** `notebooks/common/polaris_audit.py` (C1): sources and contracts, bronze mapping, actors, scope, operation categories, event objects, secret redaction, Iceberg filter masking, report enrichment.
- [x] **2** `notebooks/workload/polaris/deploy/deploy_bronze_tables.py` (C2).
- [x] **3** `notebooks/workload/polaris/bronze/bronze_ingestion.py` (C3).
- [x] **4** `notebooks/workload/polaris/silver/silver_processing.py` (C4).
- [x] **5** `materialized_views/polaris/` four views (C5).
- [x] **6** `workflows/polaris/polaris_audit.json` (`50 * * * *`), `polaris_deploy.json` (manual); `configs/*.yml` `polaris_audit_source`.
- [x] **7** Tests `tests/polaris/` (C6): examples, Hypothesis properties, notebooks with fakes, workflows and views; notebooks loaded by path (file names shared with `starrocks`).
- [x] **8** README (subproject section, layout), AGENTS.md (subprojects, test-loading rule).
- [x] **9** Verify: pytest, `scripts/code_quality.sh all`; commit (local).
