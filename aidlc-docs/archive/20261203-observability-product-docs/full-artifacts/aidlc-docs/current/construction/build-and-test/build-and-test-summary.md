# Build and Test Summary — Observability Product Docs (`20261203-observability-product-docs`)

Documentation only.
- All ten example queries run in StarRocks against the uat audit tables (2026-12-03) and return the expected data: table readers, Iceberg commits with the Spark app-id, failed runs and tries, slowest queries (masked SQL), a workflow's writes and inputs, column lineage, Spark runs joined to Polaris scans and to Airflow tries, `copy_task`. Published with the production names (`lakehouse.audit_lh`), the same tables.
- Schedules and view refresh minutes checked against `workflows/*/*_audit.json` and `materialized_views/*/*.sql`; table catalog checked against the code's column contracts.
- README anchors resolve; 502 tests pass; no secret, password or unmasked SQL text in examples.
